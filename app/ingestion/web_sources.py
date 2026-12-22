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
from urllib.request import Request, urlopen

import httpx

from app.ingestion.languages import LANGUAGE_PROFILES, SCRIPT_RANGES, SUPPORTED_LANGUAGES

logger = logging.getLogger(__name__)

class SourceFetchError(ValueError):
    """Raised when a remote source cannot be fetched safely."""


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


def fetch_url(url: str, *, max_bytes: int = 5_000_000, timeout: float = 15.0) -> tuple[bytes, str, str]:
    normalized = _validate_url(url)
    request = Request(normalized, headers={"User-Agent": "pdf-ingestion/1.0 (+text extraction)"})
    try:
        with urlopen(request, timeout=timeout) as response:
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


def crawl_website(url: str, *, language: str | None = None, max_pages: int = 100, max_depth: int = 3,
                  max_bytes: int = 50_000_000) -> tuple[str, list[str]]:
    """Crawl same-site HTML pages and return their Telugu text.

    The crawl is breadth-first: homepage -> internal links -> links found in
    each article.  Limits are safety bounds for one request, not sentence or
    Parquet storage limits.  A page is included only when it contains Telugu
    characters, but its links are still inspected so Telugu articles linked
    from an English landing page can be discovered.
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
                current, max_bytes=remaining,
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
        telugu_text = _language_text(text, language)
        if telugu_text:
            sections.append(f"Source: {normalized}\n{telugu_text}")
            sources.append(normalized)

        if depth >= max_depth:
            continue
        for link in link_soup.select("a[href]"):
            child = _internal_link(link.get("href", ""), current, root_host)
            if child and child not in visited:
                queue.append((child, depth + 1))

    if not sections:
        raise SourceFetchError(f"Website crawl found no {language} text")
    return "\n\n".join(sections), sources


async def crawl_website_async(
    url: str,
    *,
    max_pages: int = 100,
    max_depth: int = 3,
    concurrency: int = 5,
    timeout: float = 20.0,
    request_delay: float = 0.25,
    language: str | None = None,
    max_retries: int = 2,
    allowed_subdomains: tuple[str, ...] = (),
    max_bytes: int = 50_000_000,
    user_agent: str = "pdf-ingestion-crawler/1.0 (+respectful text extraction)",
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
    if on_discovered:
        await on_discovered(root, 0)

    async def schedule_links(current: str, depth: int, html: str, *, same_depth: bool = False) -> int:
        # same_depth=True is used for redirects: following a redirect must not
        # consume a depth level, otherwise a redirecting seed URL (e.g.
        # example.com -> example.com/home) hides all of its inner links.
        if depth >= max_depth and not same_depth:
            return 0
        discovered = 0
        discovered_items: list[tuple[str, int]] = []
        soup = _soup(html)
        for link in soup.select("a[href]"):
            child = _internal_link(
                link.get("href", ""), current, root_host,
                allowed_hosts=allowed_hosts,
            )
            if not child or not robots.can_fetch(user_agent, child):
                continue
            async with scheduling_lock:
                if child in seen or result.scheduled_urls >= max_pages:
                    continue
                seen.add(child)
                result.scheduled_urls += 1
                result.discovered_urls += 1
                discovered += 1
                child_depth = depth if same_depth else depth + 1
                discovered_items.append((child, child_depth))
                queue.put_nowait((child, child_depth))
        if on_discovered:
            for child, child_depth in discovered_items:
                await on_discovered(child, child_depth)
        return discovered

    async def worker(client: httpx.AsyncClient) -> None:
        while True:
            current, depth = await queue.get()
            try:
                if request_delay:
                    await asyncio.sleep(request_delay)
                page = await _fetch_crawled_page(
                    client, current, depth, timeout=timeout, max_bytes=max_bytes,
                    max_retries=max_retries, user_agent=user_agent,
                    robots=robots, allowed_hosts=allowed_hosts, language=language,
                )
                result.crawled_pages += 1
                if page.status == "success":
                    result.successful_pages += 1
                    result.extracted_characters += page.extracted_characters
                    page.discovered_urls = await schedule_links(current, depth, page.html)
                    page.html = ""
                elif page.redirect_url:
                    await schedule_links(
                        current, depth, f'<a href="{escape(page.redirect_url, quote=True)}"></a>',
                        same_depth=True,
                    )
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
        headers={"User-Agent": user_agent, "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.1"},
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
    try:
        async with httpx.AsyncClient(follow_redirects=False, timeout=httpx.Timeout(timeout)) as client:
            response = await client.get(robots_url, headers={"User-Agent": user_agent})
        if 400 <= response.status_code < 500:
            parser.parse([])  # missing/forbidden robots.txt: no crawl rules published
        elif response.is_success:
            parser.parse(response.text.splitlines())
        else:
            raise SourceFetchError(f"robots.txt returned HTTP {response.status_code}")
    except SourceFetchError:
        raise
    except Exception as exc:
        raise SourceFetchError(f"Could not read robots.txt: {exc}") from exc
    return parser


async def _fetch_crawled_page(client: httpx.AsyncClient, url: str, depth: int, *,
                              timeout: float, max_bytes: int, max_retries: int,
                              user_agent: str, robots, allowed_hosts: set[str], language: str = "te") -> CrawledPage:
    if not robots.can_fetch(user_agent, url):
        return CrawledPage(url, depth, "robots_blocked", error="Disallowed by robots.txt")
    last_error = "request failed"
    for attempt in range(max_retries + 1):
        try:
            response = await client.get(url, timeout=timeout)
            if 300 <= response.status_code < 400:
                location = response.headers.get("location")
                if location:
                    destination = _canonical_url(urljoin(url, location))
                    if _same_allowed_host(destination, urlparse(url).hostname or "", allowed_hosts):
                        return CrawledPage(url, depth, "redirect", response.status_code,
                                           error=f"Redirected to {destination}", redirect_url=destination)
                return CrawledPage(url, depth, "failed", response.status_code, error="External or invalid redirect")
            if response.status_code == 429 or response.status_code >= 500:
                last_error = f"HTTP {response.status_code}"
                if attempt < max_retries:
                    await asyncio.sleep(min(30.0, 2 ** attempt))
                    continue
            if response.status_code >= 400:
                return CrawledPage(url, depth, "failed", response.status_code, error=f"HTTP {response.status_code}")
            content_type = response.headers.get("content-type", "").split(";", 1)[0].lower()
            content = response.content
            if len(content) > max_bytes:
                return CrawledPage(url, depth, "failed", response.status_code, error="Page exceeds byte limit")
            if content_type not in {"text/html", "application/xhtml+xml"} and not _looks_like_html(content):
                return CrawledPage(url, depth, "skipped", response.status_code, error="Not an HTML page")
            html = content.decode(response.encoding or "utf-8", errors="replace")
            soup = _soup(html)
            text = _language_text(_article_text(html, soup), language)
            # Some news sites put the article in DOM containers that
            # Trafilatura intentionally rejects. Fall back to sanitized DOM
            # text before declaring the page empty.
            if not text:
                text = _language_text(_dom_text(html), language)
            page = CrawledPage(url, depth, "success", response.status_code, text=text,
                               extracted_characters=len(text))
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
    profile = LANGUAGE_PROFILES.get(language)
    if profile is None or profile.script in (None, "latin"):
        return None
    start, end = SCRIPT_RANGES[profile.script]
    return re.compile(f"[\\u{start:04X}-\\u{end:04X}]")


def validate_crawl_language(language: str | None) -> str | None:
    if language is None or not str(language).strip() or str(language).strip().lower() == "auto":
        return None
    language = str(language).strip().lower()
    if language not in SUPPORTED_LANGUAGES:
        raise ValueError(f"Unsupported language '{language}'. Supported: {', '.join(sorted(SUPPORTED_LANGUAGES))}")
    return language


def _language_text(text: str, language: str | None = None) -> str:
    """Keep only sentences written in the script of ``language``.

    Article extractors frequently place multiple sentences on one line, so
    split on common sentence terminators (including the danda) before
    filtering; a line-level filter would keep unrelated English sentences
    that sit next to the target-language text.

    Hindi and Marathi share Devanagari, Bengali and Assamese share the Bengali
    script: the script filter keeps both, and the pipeline's language detector
    (given ``language`` as a hint) tells them apart later.
    """
    script = _script_regex(language)
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    sentences = []
    for line in lines:
        sentences.extend(part.strip() for part in re.split(r"(?<=[.!?\u0964\u0965\u06d4])\s+", line) if part.strip())
    if language is None:
        indic_scripts = {
            _script_regex(code) for code in SUPPORTED_LANGUAGES
            if code != "en" and _script_regex(code) is not None
        }
        keep = lambda sentence: any(pattern.search(sentence) for pattern in indic_scripts)
    elif script is not None:
        keep = lambda sentence: bool(script.search(sentence))
    else:  # English: mostly ASCII letters, long enough to be a real sentence
        def keep(sentence: str) -> bool:
            letters = [c for c in sentence if c.isalpha()]
            return len(letters) >= 20 and sum(c.isascii() for c in letters) / len(letters) >= 0.9
    # Do not discard all content here because of a page-level Unicode quality
    # heuristic. The normal ingestion pipeline performs the authoritative
    # normalization and quality handling after crawl persistence.
    return "\n".join(sentence for sentence in sentences if keep(sentence))


def _telugu_text(text: str) -> str:
    return _language_text(text, "te")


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

    if not re.fullmatch(r"[a-z]{2,12}", language):
        raise SourceFetchError("Wikipedia language must be a lowercase language code")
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
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved:
            raise SourceFetchError("Private and local network URLs are not allowed")
    return parsed.geturl()
