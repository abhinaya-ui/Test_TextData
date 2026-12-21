"""Safe, bounded web and Wikipedia source retrieval."""

from __future__ import annotations

import ipaddress
import re
import socket
from collections import deque
from html import unescape
from urllib.parse import quote, urljoin, urlparse
from urllib.request import Request, urlopen

class SourceFetchError(ValueError):
    """Raised when a remote source cannot be fetched safely."""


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
