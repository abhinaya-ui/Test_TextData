"""Safe, bounded web and Wikipedia source retrieval."""

from __future__ import annotations

import asyncio
import ipaddress
import logging
import re
import socket
from collections import deque
from dataclasses import dataclass, field
from html import escape, unescape
from typing import Awaitable, Callable
from urllib.parse import parse_qsl, quote, urlencode, urldefrag, urljoin, urlparse, urlunparse
from urllib.request import HTTPRedirectHandler, Request, build_opener, urlopen

import httpx

from app.ingestion.languages import (
    detect_language_info, get_language_profile, language_profiles, normalize_code,
    script_ranges, supported_languages,
)
from app.ingestion.deduplication import stable_id

logger = logging.getLogger(__name__)

# A normal browser-style user agent is important for public sites that reject
# the default ``python-httpx``/bot signatures.  This does not bypass login,
# robots.txt, CAPTCHAs, or any other access control.
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36 "
    "pdf-ingestion/1.0 (+text extraction)"
)
_ORIGINAL_URLOPEN = urlopen

class SourceFetchError(ValueError):
    """Raised when a remote source cannot be fetched safely."""


class RobotsFetchError(SourceFetchError, ConnectionError):
    """A transient robots.txt dependency failure that the worker may retry."""


class _SafeRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        destination = _validate_url(newurl)
        return super().redirect_request(req, fp, code, msg, headers, destination)


def _safe_urlopen(request: Request, timeout: float):
    # Preserve the test seam while production uses a redirect handler that
    # validates every hop before following it.
    if urlopen is not _ORIGINAL_URLOPEN:
        return urlopen(request, timeout=timeout)
    return build_opener(_SafeRedirectHandler()).open(request, timeout=timeout)


@dataclass
class CrawledPage:
    url: str
    depth: int
    status: str
    http_status: int | None = None
    text: str = ""
    extracted_characters: int = 0
    discovered_urls: int = 0
    error: str | None = None
    html: str = ""
    redirect_url: str | None = None
    url_id: str = ""
    raw_text: str = ""
    raw_metadata: dict = field(default_factory=dict)
    extraction_output: dict = field(default_factory=dict)
    discovered_links: list[str] = field(default_factory=list)
    language: str | None = None
    language_mode: str = "auto"
    excluded_characters: int = 0


@dataclass
class CrawlResult:
    seed_url: str
    discovered_urls: int = 0
    scheduled_urls: int = 0
    crawled_pages: int = 0
    successful_pages: int = 0
    failed_urls: int = 0
    extracted_characters: int = 0
    pages: list[CrawledPage] = field(default_factory=list)


def _request_headers(user_agent: str = DEFAULT_USER_AGENT, language: str | None = None) -> dict[str, str]:
    profile = get_language_profile(language)
    tags = sorted(profile.bcp47_tags, key=lambda tag: "-" in tag, reverse=True) if profile else ("en-US", "en")
    return {
        "User-Agent": user_agent or DEFAULT_USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,text/plain;q=0.8,*/*;q=0.1",
        "Accept-Language": ",".join(f"{tag};q={max(0.1, 1 - index * 0.1):.1f}" for index, tag in enumerate(tags)),
        "Cache-Control": "no-cache",
    }


def fetch_url(
    url: str, *, max_bytes: int = 5_000_000, timeout: float = 15.0,
    user_agent: str = DEFAULT_USER_AGENT, language: str | None = None,
) -> tuple[bytes, str, str]:
    from app.core.config import get_settings
    max_bytes = min(max_bytes, int(getattr(get_settings(), "remote_max_bytes", max_bytes)))
    normalized = _validate_url(url)
    request = Request(normalized, headers=_request_headers(user_agent, language))
    try:
        with _safe_urlopen(request, timeout=timeout) as response:
            content_type = response.headers.get_content_type()
            content = response.read(max_bytes + 1)
    except Exception as exc:
        raise SourceFetchError(f"Could not fetch URL: {exc}") from exc
    if len(content) > max_bytes:
        raise SourceFetchError(f"Remote content exceeds the {max_bytes} byte limit")
    return content, content_type, normalized


def html_to_text(content: bytes, content_type: str = "text/html") -> str:
    from bs4 import BeautifulSoup

    encoding = "utf-8"
    soup = BeautifulSoup(content.decode(encoding, errors="replace"), "html.parser")
    for node in soup(["script", "style", "noscript", "nav", "footer", "header", "aside"]):
        node.decompose()
    return unescape(soup.get_text("\n", strip=True))


def crawl_website(url: str, *, language: str | None = None, language_mode: str = "auto",
                  max_pages: int = 100, max_depth: int = 3,
                  max_bytes: int = 50_000_000) -> tuple[str, list[str]]:
    """Crawl same-site HTML pages and return text according to language mode.

    The crawl is breadth-first: homepage -> internal links -> links found in
    each article. Limits are safety bounds for one request, not sentence or
    Parquet storage limits. Auto and hint modes retain all extracted text;
    strict mode applies authoritative sentence-level detection.
    """
    from bs4 import BeautifulSoup

    root = _canonical_url(_validate_url(url))
    root_host = (urlparse(root).hostname or "").lower()
    queue = deque([(root, 0)])
    visited: set[str] = set()
    sections: list[str] = []
    sources: list[str] = []
    total_bytes = 0

    while queue and len(visited) < max_pages:
        current, depth = queue.popleft()
        current = _canonical_url(current)
        if current in visited:
            continue
        visited.add(current)
        if total_bytes >= max_bytes:
            break
        remaining = max_bytes - total_bytes
        try:
            content, content_type, normalized = fetch_url(
                current, max_bytes=remaining, language=language,
            )
        except SourceFetchError:
            # One broken link must not discard text already collected.
            continue
        total_bytes += len(content)
        if not _is_html_content(content_type, normalized):
            continue

        html = content.decode("utf-8", errors="replace")
        # _article_text() strips nav/header/footer/aside from the soup it is
        # given, so links must be read from a separate, untouched soup.
        link_soup = BeautifulSoup(html, "html.parser")
        text = _article_text(html, BeautifulSoup(html, "html.parser"))
        page_text = _language_text(text, language, language_mode)
        if page_text:
            sections.append(page_text)
            sources.append(normalized)

        if depth >= max_depth:
            continue
        for link in link_soup.select("a[href]"):
            child = _internal_link(link.get("href", ""), current, root_host)
            if child and child not in visited:
                queue.append((child, depth + 1))

    if not sections:
        raise SourceFetchError(f"Website crawl found no content matching language mode {language_mode}")
    return "\n\n".join(sections), sources


async def crawl_website_async(
    url: str,
    *,
    max_pages: int = 100,
    max_depth: int = 10,
    concurrency: int = 5,
    timeout: float = 20.0,
    request_delay: float = 0.25,
    language: str | None = None,
    language_mode: str = "auto",
    resume_pages: dict[str, dict] | None = None,
    max_retries: int = 2,
    allowed_subdomains: tuple[str, ...] = (),
    max_bytes: int = 50_000_000,
    user_agent: str = DEFAULT_USER_AGENT,
    on_page: Callable[[CrawledPage], Awaitable[None]] | None = None,
    on_discovered: Callable[[str, int], Awaitable[None]] | None = None,
    on_progress: Callable[[CrawlResult], Awaitable[None]] | None = None,
) -> CrawlResult:
    """Asynchronously crawl a website with bounded concurrency.

    The crawler only schedules canonical same-site URLs, consults robots.txt,
    follows redirects only when the destination remains allowed, and never
    attempts authentication or anti-bot bypasses.  ``on_page`` is called for
    every fetched HTML page, including failed pages, so callers can persist
    durable crawl progress without waiting for the entire crawl to finish.
    """
    if max_pages < 1 or max_depth < 0 or concurrency < 1 or timeout <= 0:
        raise SourceFetchError("Invalid crawl limits")
    root = _canonical_url(_validate_url(url))
    root_parsed = urlparse(root)
    root_host = (root_parsed.hostname or "").lower()
    language = validate_crawl_language(language)
    if language_mode not in {"auto", "hint", "strict"}:
        raise SourceFetchError("language_mode must be auto, hint, or strict")
    allowed_hosts = {host.lower().strip().lstrip("*.") for host in allowed_subdomains if host.strip()}
    allowed_hosts.add(root_host)
    # example.com and www.example.com are the same site; many sites redirect
    # between them, which would otherwise end the crawl at the first page.
    allowed_hosts.add(root_host[4:] if root_host.startswith("www.") else f"www.{root_host}")
    robots = await _load_robots(root, user_agent=user_agent, timeout=timeout)
    result = CrawlResult(seed_url=root, discovered_urls=1, scheduled_urls=1)
    queue: asyncio.Queue[tuple[str, int]] = asyncio.Queue()
    queue.put_nowait((root, 0))
    seen = {root}
    scheduling_lock = asyncio.Lock()
    redirect_hops = 0
    if on_discovered:
        await on_discovered(root, 0)

    async def schedule_links(
        current: str,
        depth: int,
        html: str,
        *,
        same_depth: bool = False,
        is_redirect: bool = False,
    ) -> int:
        nonlocal redirect_hops
        # same_depth=True is used for redirects: following a redirect must not
        # consume a depth level, otherwise a redirecting seed URL (e.g.
        # example.com -> example.com/home) hides all of its inner links.
        if depth >= max_depth and not same_depth:
            return 0
        if is_redirect and redirect_hops >= 5:
            return 0
        discovered = 0
        discovered_items: list[tuple[str, int]] = []
        soup = _soup(html)
        for link in soup.select("a[href]"):
            child = _internal_link(
                link.get("href", ""), current, root_host,
                allowed_hosts=allowed_hosts,
            )
            # Redirect targets are crawl results, rather than user-authored
            # links.  Queue them even when robots.txt disallows them so the
            # fetcher can record an explicit ``robots_blocked`` page instead
            # of silently losing the redirect.  The fetcher still performs
            # the robots check before making any request.
            if not child or (not is_redirect and not robots.can_fetch(user_agent, child)):
                continue
            async with scheduling_lock:
                if child in seen:
                    continue
                # A redirect target is required to resolve the seed URL and
                # must not consume the caller's content-page budget. Keep a
                # separate small hop bound so redirect chains remain safe.
                if not is_redirect and result.scheduled_urls >= max_pages:
                    continue
                seen.add(child)
                result.scheduled_urls += 1
                result.discovered_urls += 1
                discovered += 1
                if is_redirect:
                    redirect_hops += 1
                child_depth = depth if same_depth else depth + 1
                discovered_items.append((child, child_depth))
                queue.put_nowait((child, child_depth))
        if on_discovered:
            for child, child_depth in discovered_items:
                await on_discovered(child, child_depth)
        return discovered

    async def schedule_redirect(current: str, destination: str, depth: int) -> bool:
        """Queue a redirect target without collapsing meaningful slash forms."""
        nonlocal redirect_hops
        if redirect_hops >= 5 or destination == current:
            return False
        if not _same_allowed_host(destination, root_host, allowed_hosts):
            return False
        async with scheduling_lock:
            if destination in seen:
                return False
            seen.add(destination)
            result.scheduled_urls += 1
            result.discovered_urls += 1
            redirect_hops += 1
            queue.put_nowait((destination, depth))
        if on_discovered:
            await on_discovered(destination, depth)
        return True

    async def worker(client: httpx.AsyncClient) -> None:
        while True:
            current, depth = await queue.get()
            try:
                if request_delay:
                    await asyncio.sleep(request_delay)
                saved = (resume_pages or {}).get(current)
                if saved and saved.get("status") == "success":
                    page = CrawledPage(current, depth, "success", saved.get("http_status"),
                                       saved.get("text", ""), saved.get("extracted_characters", 0),
                                       saved.get("discovered_urls", 0), url_id=saved.get("url_id", ""),
                                       raw_text=saved.get("raw_text", saved.get("text", "")),
                                       discovered_links=saved.get("discovered_links", []),
                                       language=saved.get("language"), language_mode=language_mode)
                else:
                    page = await _fetch_crawled_page(
                        client, current, depth, timeout=timeout, max_bytes=max_bytes,
                        max_retries=max_retries, user_agent=user_agent,
                        robots=robots, allowed_hosts=allowed_hosts, language=language,
                        language_mode=language_mode,
                    )
                result.crawled_pages += 1
                if page.status == "success":
                    result.successful_pages += 1
                    result.extracted_characters += page.extracted_characters
                    if page.html:
                        link_soup = _soup(page.html)
                        page.discovered_links = [_internal_link(link.get("href", ""), current, root_host,
                                                               allowed_hosts=allowed_hosts)
                                                 for link in link_soup.select("a[href]")]
                        page.discovered_links = [link for link in page.discovered_links if link]
                    page.discovered_urls = await schedule_links(
                        current, depth,
                        page.html or "".join(f'<a href="{escape(link, quote=True)}"></a>' for link in page.discovered_links),
                    )
                    page.html = ""
                elif page.redirect_url:
                    await schedule_redirect(current, page.redirect_url, depth)
                else:
                    result.failed_urls += 1
                result.pages.append(page)
                if on_page:
                    await on_page(page)
                if on_progress:
                    await on_progress(result)
            except Exception as exc:
                result.failed_urls += 1
                failed = CrawledPage(current, depth, "failed", error=str(exc)[:2000])
                result.pages.append(failed)
                logger.exception("Website crawl page failed: %s", current)
                if on_page:
                    await on_page(failed)
                if on_progress:
                    await on_progress(result)
            finally:
                queue.task_done()

    limits = httpx.Limits(max_connections=concurrency, max_keepalive_connections=concurrency)
    async with httpx.AsyncClient(
        follow_redirects=False,
        limits=limits,
        timeout=httpx.Timeout(timeout),
        headers=_request_headers(user_agent, language),
    ) as client:
        workers = [asyncio.create_task(worker(client)) for _ in range(concurrency)]
        await queue.join()
        for task in workers:
            task.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
    return result


async def _load_robots(root: str, *, user_agent: str, timeout: float):
    from urllib.robotparser import RobotFileParser

    parsed = urlparse(root)
    robots_url = f"{parsed.scheme}://{parsed.netloc}/robots.txt"
    parser = RobotFileParser(robots_url)
    last_error = None
    for attempt in range(3):
        try:
            async with httpx.AsyncClient(follow_redirects=False, timeout=httpx.Timeout(timeout)) as client:
                response = await client.get(robots_url, headers={"User-Agent": user_agent})
            if 400 <= response.status_code < 500:
                parser.parse([])  # missing/forbidden robots.txt: no crawl rules published
                return parser
            if response.is_success:
                parser.parse(response.text.splitlines())
                return parser
            last_error = f"robots.txt returned HTTP {response.status_code}"
        except (httpx.TimeoutException, httpx.RequestError) as exc:
            last_error = str(exc)
        if attempt < 2:
            await asyncio.sleep(2 ** attempt)
    raise RobotsFetchError(
        f"Could not read robots.txt after 3 attempts: {last_error or 'unknown error'}"
    )


async def _fetch_crawled_page(client: httpx.AsyncClient, url: str, depth: int, *,
                              timeout: float, max_bytes: int, max_retries: int,
                              user_agent: str, robots, allowed_hosts: set[str], language: str | None = None,
                              language_mode: str = "auto") -> CrawledPage:
    if not robots.can_fetch(user_agent, url):
        return CrawledPage(url, depth, "robots_blocked", error="Disallowed by robots.txt")
    last_error = "request failed"
    for attempt in range(max_retries + 1):
        try:
            response = await client.get(url, timeout=timeout)
            if 300 <= response.status_code < 400:
                location = response.headers.get("location")
                if location:
                    # Do not canonicalize away a trailing slash here. Servers
                    # commonly redirect /te -> /te/, and those can be distinct
                    # HTTP endpoints even though normal crawl deduplication
                    # treats them as equivalent.
                    destination = urljoin(url, location)
                    try:
                        destination = _validate_url(destination)
                    except SourceFetchError:
                        destination = ""
                    if destination and _same_allowed_host(destination, urlparse(url).hostname or "", allowed_hosts):
                        return CrawledPage(url, depth, "redirect", response.status_code,
                                           error=f"Redirected to {destination}", redirect_url=destination)
                return CrawledPage(url, depth, "failed", response.status_code, error="External or invalid redirect")
            if response.status_code == 429 or response.status_code >= 500:
                last_error = f"HTTP {response.status_code}"
                if attempt < max_retries:
                    await asyncio.sleep(min(30.0, 2 ** attempt))
                    continue
            if response.status_code >= 400:
                message = f"HTTP {response.status_code}"
                if response.status_code == 403:
                    message += " (the site denied automated access; upload the page/PDF or use an authorized source)"
                return CrawledPage(url, depth, "failed", response.status_code, error=message)
            content_type = response.headers.get("content-type", "").split(";", 1)[0].lower()
            content = response.content
            if len(content) > max_bytes:
                return CrawledPage(url, depth, "failed", response.status_code, error="Page exceeds byte limit")
            if content_type not in {"text/html", "application/xhtml+xml"} and not _looks_like_html(content):
                return CrawledPage(url, depth, "skipped", response.status_code, error="Not an HTML page")
            html = content.decode(response.encoding or "utf-8", errors="replace")
            soup = _soup(html)
            raw_text = _article_text(html, soup)
            text = _language_text(raw_text, language, language_mode)
            # Some news sites put the article in DOM containers that
            # Trafilatura intentionally rejects. Fall back to sanitized DOM
            # text before declaring the page empty.
            if not text:
                raw_text = _dom_text(html)
                text = _language_text(raw_text, language, language_mode)
            page = CrawledPage(url, depth, "success", response.status_code, text=text,
                               extracted_characters=len(text), url_id=stable_id("url", _canonical_url(url)),
                               raw_text=raw_text, language=language, language_mode=language_mode,
                               raw_metadata={"content_type": content_type, "attempt": attempt + 1},
                               extraction_output={"text_characters": len(text)})
            page.excluded_characters = max(0, len(raw_text) - len(text)) if language_mode == "strict" else 0
            page.html = html
            return page
        except (httpx.TimeoutException, httpx.RequestError) as exc:
            last_error = str(exc)[:500]
            if attempt < max_retries:
                await asyncio.sleep(min(30.0, 2 ** attempt))
    return CrawledPage(url, depth, "failed", error=last_error)


def _article_text(html: str, soup) -> str:
    """Extract readable article text while retaining a DOM fallback."""
    for node in soup(["script", "style", "noscript", "nav", "footer", "header", "aside", "form"]):
        node.decompose()
    try:
        import trafilatura
        extracted = trafilatura.extract(html, include_comments=False, include_tables=True)
        if extracted:
            return unescape(extracted)
    except ImportError:
        pass
    return unescape(soup.get_text("\n", strip=True))


def _script_regex(language: str | None):
    """Regex matching letters of the script used by ``language`` (None for Latin/English)."""
    profile = get_language_profile(language)
    if profile is None or profile.script in (None, "latin"):
        return None
    start, end = script_ranges()[profile.script]
    return re.compile(f"[\\u{start:04X}-\\u{end:04X}]")


def validate_crawl_language(language: str | None) -> str | None:
    if language is None or not str(language).strip() or str(language).strip().lower() == "auto":
        return None
    profile = get_language_profile(str(language).strip())
    if not profile:
        raise ValueError(f"Unsupported or disabled language '{language}'")
    return profile.code


def _language_text(text: str, language: str | None = None, mode: str | None = None) -> str:
    """Apply an explicit mode without using script as a language label."""
    if mode is None:
        mode = "strict" if language else "auto"
    if mode not in {"auto", "hint", "strict"}:
        raise ValueError("language mode must be auto, hint, or strict")
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    sentences = []
    for line in lines:
        sentences.extend(part.strip() for part in re.split(r"(?<=[.!?\u0964\u0965\u06d4])\s+", line) if part.strip())
    if mode in {"auto", "hint"}:
        return "\n".join(sentences)
    return "\n".join(sentence for sentence in sentences
                     if detect_language_info(sentence, language, mode="strict").language == language)


def _telugu_text(text: str) -> str:
    return _language_text(text, "te", "strict")


_BAD_SENTENCE_FLAGS = {"private_use_characters", "unicode_replacement_characters", "invalid_virama_usage"}


def _sentence_is_clean(sentence: str) -> bool:
    """Reject sentences with decoding damage (U+FFFD, private-use or stray virama).

    The text validator rejects a whole document for a single such character, so
    one damaged sentence must be dropped here rather than lose its page.
    """
    from app.ingestion.textquality import _quality_flags
    return not (set(_quality_flags(sentence)) & _BAD_SENTENCE_FLAGS)


def _dom_text(html: str) -> str:
    soup = _soup(html)
    for node in soup(["script", "style", "noscript", "nav", "footer", "header", "aside", "form"]):
        node.decompose()
    return unescape(soup.get_text("\n", strip=True))


def _looks_like_html(content: bytes) -> bool:
    sample = content[:4096].lstrip().lower()
    return any(marker in sample for marker in (b"<html", b"<!doctype html", b"<body", b"<main", b"<article"))


def _canonical_url(url: str) -> str:
    without_fragment = urldefrag(url)[0]
    parsed = urlparse(without_fragment)
    tracking_keys = {
        "fbclid", "gclid", "mc_cid", "mc_eid", "ref", "referrer", "source",
    }
    query = [(key, value) for key, value in parse_qsl(parsed.query, keep_blank_values=True)
             if key.lower() not in tracking_keys and not key.lower().startswith("utm_")]
    normalized = parsed._replace(query=urlencode(sorted(query)), fragment="")
    return urlunparse(normalized).rstrip("/") or url


def _internal_link(href: str, current: str, root_host: str, *,
                   allowed_hosts: set[str] | None = None) -> str | None:
    href = href.strip()
    if not href or href.startswith(("#", "mailto:", "tel:", "javascript:")):
        return None
    candidate = _canonical_url(urljoin(current, href))
    parsed = urlparse(candidate)
    if parsed.scheme not in {"http", "https"} or not _same_allowed_host(
        candidate, root_host, allowed_hosts or {root_host},
    ):
        return None
    if re.search(r"/(?:login|signin|sign-in|register|signup|account|user)(?:/|$)", parsed.path.lower()):
        return None
    if parsed.path.lower().endswith((
        ".pdf", ".jpg", ".jpeg", ".png", ".gif", ".svg", ".webp", ".zip", ".mp4", ".mp3",
        ".css", ".js", ".xml", ".json",
    )):
        return None
    return candidate


def _same_allowed_host(url: str, root_host: str, allowed_hosts: set[str]) -> bool:
    host = (urlparse(url).hostname or "").lower()
    return host in allowed_hosts


def _soup(html: str):
    from bs4 import BeautifulSoup
    return BeautifulSoup(html, "html.parser")


def _is_html_content(content_type: str, url: str) -> bool:
    return content_type in {"text/html", "application/xhtml+xml"} or not urlparse(url).path.rsplit("/", 1)[-1].count(".")


def crawl_wikipedia(title: str, *, language: str = "en", depth: int = 0,
                    max_pages: int = 5, max_bytes: int = 5_000_000) -> tuple[str, list[str]]:
    """Crawl Wikipedia article pages and return one combined text source."""
    from bs4 import BeautifulSoup

    language = validate_crawl_language(language)
    if not language:
        raise SourceFetchError("Wikipedia language must be a registered language code")
    if not title.strip():
        raise SourceFetchError("Wikipedia title is required")
    if depth < 0 or depth > 2 or max_pages < 1 or max_pages > 25:
        raise SourceFetchError("Wikipedia depth must be 0-2 and max_pages must be 1-25")
    root = f"https://{language}.wikipedia.org/wiki/{quote(title.strip().replace(' ', '_'), safe='')}"
    queue = deque([(root, 0)])
    visited: set[str] = set()
    sections: list[str] = []
    sources: list[str] = []
    total_bytes = 0
    while queue and len(sources) < max_pages:
        url, current_depth = queue.popleft()
        if url in visited:
            continue
        visited.add(url)
        content, content_type, normalized = fetch_url(url, max_bytes=max_bytes - total_bytes)
        total_bytes += len(content)
        text = html_to_text(content, content_type)
        if text:
            sections.append(f"Source: {normalized}\n{text}")
            sources.append(normalized)
        if current_depth >= depth:
            continue
        soup = BeautifulSoup(content.decode("utf-8", errors="replace"), "html.parser")
        for link in soup.select("a[href^='/wiki/']"):
            href = link.get("href", "")
            if ":" in href.split("/wiki/", 1)[-1].split("#", 1)[0]:
                continue
            child = urljoin(root, href.split("#", 1)[0])
            if child not in visited:
                queue.append((child, current_depth + 1))
    if not sections:
        raise SourceFetchError("Wikipedia page contained no readable text")
    return "\n\n".join(sections), sources


def _validate_url(url: str) -> str:
    parsed = urlparse(url.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise SourceFetchError("Only http:// and https:// URLs are allowed")
    try:
        addresses = socket.getaddrinfo(parsed.hostname, None)
    except socket.gaierror as exc:
        raise SourceFetchError("URL host could not be resolved") from exc
    for address in addresses:
        ip = ipaddress.ip_address(address[4][0])
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_unspecified:
            raise SourceFetchError("Private and local network URLs are not allowed")
        if str(ip) in {"169.254.169.254", "169.254.170.2", "100.100.100.200"}:
            raise SourceFetchError("Cloud instance metadata endpoints are not allowed")
    return parsed.geturl()
