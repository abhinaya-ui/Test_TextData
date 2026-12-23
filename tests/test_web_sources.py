from app.ingestion import web_sources
import pytest


def test_crawl_website_follows_internal_links_and_collects_telugu(monkeypatch):
    pages = {
        "https://example.com": (
            b'<html><body><a href="/article">article</a>'
            b'<a href="https://other.example/article">external</a></body></html>',
            "text/html",
        ),
        "https://example.com/article": (
            "<html><body><article>తెలుగు కథనం. English.</article></body></html>".encode(),
            "text/html",
        ),
    }

    def fake_fetch(url, **kwargs):
        content, content_type = pages[url]
        return content, content_type, url

    monkeypatch.setattr(web_sources, "fetch_url", fake_fetch)
    text, sources = web_sources.crawl_website(
        "https://example.com/", max_pages=10, max_depth=2,
    )

    assert sources == ["https://example.com/article"]
    assert "తెలుగు" in text
    assert "English." not in text


def test_internal_link_filter_removes_tracking_login_and_external_urls():
    assert web_sources._internal_link(
        "/article?utm_source=home&id=7#top", "https://example.com/", "example.com",
    ) == "https://example.com/article?id=7"
    assert web_sources._internal_link(
        "/login", "https://example.com/", "example.com",
    ) is None
    assert web_sources._internal_link(
        "https://other.example/article", "https://example.com/", "example.com",
    ) is None


@pytest.mark.parametrize(
    ("language", "text", "expected"),
    [
        ("hi", "यह हिंदी वाक्य है। This is English.", "हिंदी"),
        ("mr", "हा मराठी वाक्य आहे। English.", "मराठी"),
        ("ta", "இது தமிழ் வாக்கியம். English.", "தமிழ்"),
        ("kn", "ಇದು ಕನ್ನಡ ವಾಕ್ಯ. English.", "ಕನ್ನಡ"),
        ("ml", "ഇത് മലയാളം വാക്യം. English.", "മലയാളം"),
    ],
)
def test_language_filter_supports_multiple_indian_scripts(language, text, expected):
    assert expected in web_sources._language_text(text, language)
    assert "English." not in web_sources._language_text(text, language)


def test_language_filter_auto_detects_supported_indic_scripts():
    text = "यह हिंदी वाक्य है। తెలుగు వాక్యం ఉంది. English."
    result = web_sources._language_text(text)
    assert "हिंदी" in result
    assert "తెలుగు" in result
    assert "English." in result


def test_language_filter_auto_keeps_supported_english_text():
    result = web_sources._language_text("A short English sentence. తెలుగు వాక్యం ఉంది.")
    assert "English sentence." in result
    assert "తెలుగు" in result


def test_fetch_url_sends_browser_compatible_and_language_headers(monkeypatch):
    captured = {}

    class Headers(dict):
        def get_content_type(self):
            return "text/html"

    class Response:
        headers = Headers({"content-type": "text/html"})

        def read(self, _limit):
            return b"<html><body>content</body></html>"

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

    def fake_urlopen(request, timeout):
        captured.update(request.headers)
        assert timeout == 3
        return Response()

    monkeypatch.setattr(web_sources, "urlopen", fake_urlopen)
    web_sources.fetch_url("https://example.com", timeout=3, language="ta")
    assert "Mozilla/5.0" in captured["User-agent"]
    assert captured["Accept-language"].startswith("ta-IN")


@pytest.mark.asyncio
async def test_async_crawler_retries_http_errors_and_reports_progress(monkeypatch):
    class Robots:
        def can_fetch(self, user_agent, url):
            return True

    class Response:
        def __init__(self, status, content=b"<html></html>"):
            self.status_code = status
            self.content = content
            self.headers = {"content-type": "text/html"}
            self.encoding = "utf-8"

    class Client:
        def __init__(self, *args, **kwargs):
            self.calls = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def get(self, url, **kwargs):
            self.calls += 1
            return Response(500)

    monkeypatch.setattr(web_sources, "_load_robots", lambda *args, **kwargs: _awaitable(Robots()))
    monkeypatch.setattr(web_sources.httpx, "AsyncClient", Client)
    result = await web_sources.crawl_website_async(
        "https://example.com", max_pages=1, max_retries=1, request_delay=0,
    )

    assert result.crawled_pages == 1
    assert result.failed_urls == 1
    assert result.pages[0].http_status == 500


@pytest.mark.parametrize(
    ("locale", "content"),
    [
        ("te", "తెలుగు కథనం."),
        ("ta", "தமிழ் செய்தி."),
        ("ml", "മലയാളം വാർത്ത."),
        ("gu", "ગુજરાતી સમાચાર."),
    ],
)
@pytest.mark.asyncio
async def test_async_crawler_follows_same_site_redirect_to_any_localized_page(
    monkeypatch, locale, content,
):
    class Robots:
        def can_fetch(self, user_agent, url):
            return True

    class Response:
        def __init__(self, status, content=b"", headers=None):
            self.status_code = status
            self.content = content
            self.headers = headers or {"content-type": "text/html"}
            self.encoding = "utf-8"

    class Client:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def get(self, url, **kwargs):
            if url == "https://example.com":
                return Response(302, headers={"location": f"/{locale}/"})
            return Response(200, f"<html><body><article>{content}</article></body></html>".encode())

    monkeypatch.setattr(web_sources, "_load_robots", lambda *args, **kwargs: _awaitable(Robots()))
    monkeypatch.setattr(web_sources.httpx, "AsyncClient", Client)
    result = await web_sources.crawl_website_async(
        "https://example.com", max_pages=1, max_retries=0, request_delay=0,
    )

    assert result.discovered_urls == 2
    assert result.crawled_pages == 2
    assert result.successful_pages == 1
    assert result.pages[0].status == "redirect"
    assert result.pages[1].url == f"https://example.com/{locale}/"
    assert content[:-1] in result.pages[1].text


@pytest.mark.asyncio
async def test_robots_connection_failure_retries_and_is_transient(monkeypatch):
    calls = 0

    class Client:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def get(self, url, **kwargs):
            nonlocal calls
            calls += 1
            raise web_sources.httpx.ConnectError("offline")

    monkeypatch.setattr(web_sources.httpx, "AsyncClient", Client)
    monkeypatch.setattr(web_sources.asyncio, "sleep", _awaitable)
    with pytest.raises(web_sources.RobotsFetchError, match="after 3 attempts"):
        await web_sources._load_robots("https://example.com", user_agent="test", timeout=1)
    assert calls == 3


async def _awaitable(value):
    return value

