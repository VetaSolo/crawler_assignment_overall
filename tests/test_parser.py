"""
Day 2 tests for HTMLParser and fetch_and_parse integration.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest

from main import AsyncCrawler
from models import FetchResult, FetchStatus
from main import HTMLParser
from utils import is_valid_http_url


pytestmark = pytest.mark.asyncio


SAMPLE_HTML = """
<!DOCTYPE html>
<html>
<head>
  <title>Sample Page</title>
  <meta name="description" content="A demo page for tests">
  <meta name="keywords" content="crawler, async, python">
  <meta property="og:title" content="OG Sample">
</head>
<body>
  <h1>Welcome</h1>
  <h2>Section</h2>
  <h3>Details</h3>
  <p>Hello <b>world</b> from the sample page.</p>
  <a href="/about">About</a>
  <a href="https://example.com/docs">Docs</a>
  <a href="https://other.test/page">External</a>
  <a href="#fragment">Skip</a>
  <a href="javascript:void(0)">Skip JS</a>
  <a href="mailto:a@b.c">Skip mail</a>
  <img src="/logo.png" alt="Logo">
  <img src="https://cdn.example.com/a.jpg" alt="Banner">
  <ul>
    <li>One</li>
    <li>Two</li>
  </ul>
  <ol>
    <li>First</li>
  </ol>
  <table>
    <tr><th>Name</th><th>Value</th></tr>
    <tr><td>alpha</td><td>1</td></tr>
  </table>
  <script>var x = 1;</script>
</body>
</html>
"""

BROKEN_HTML = """
<html><head><title>Broken
<body><h1>Still works
<a href='/rel'>Rel
<img src='pic.png'
<ul><li>Item
"""


async def test_parse_valid_html() -> None:
    parser = HTMLParser()
    data = await parser.parse_html(SAMPLE_HTML, "https://example.com/home")

    assert data["title"] == "Sample Page"
    assert data["metadata"]["description"] == "A demo page for tests"
    assert data["metadata"]["keywords"] == "crawler, async, python"
    assert "Hello world" in data["text"]
    assert "var x" not in data["text"]
    assert data["text_length"] > 0
    assert data["error"] is None


async def test_extract_links_absolute_and_relative() -> None:
    parser = HTMLParser()
    data = await parser.parse_html(SAMPLE_HTML, "https://example.com/home")
    links = data["links"]

    assert "https://example.com/about" in links
    assert "https://example.com/docs" in links
    assert "https://other.test/page" in links
    assert all(link.startswith("http") for link in links)
    assert not any("#fragment" in link for link in links)


async def test_same_domain_filter() -> None:
    parser = HTMLParser(same_domain_only=True)
    data = await parser.parse_html(SAMPLE_HTML, "https://example.com/home")
    links = data["links"]

    assert "https://example.com/about" in links
    assert "https://other.test/page" not in links


async def test_broken_html_still_returns_partial() -> None:
    parser = HTMLParser()
    data = await parser.parse_html(BROKEN_HTML, "https://example.com/")

    assert data["url"] == "https://example.com/"
    # BeautifulSoup recovers enough to get title and/or link
    assert data["title"] or data["links"] or data["text"]
    assert "https://example.com/rel" in data["links"] or data["title"] == "Broken"


async def test_extract_images_headings_tables_lists() -> None:
    parser = HTMLParser()
    data = await parser.parse_html(SAMPLE_HTML, "https://example.com/")

    assert data["images_count"] == 2
    assert data["images"][0]["src"] == "https://example.com/logo.png"
    assert data["images"][0]["alt"] == "Logo"

    levels = {h["level"] for h in data["headings"]}
    assert levels == {"h1", "h2", "h3"}

    assert len(data["tables"]) == 1
    assert data["tables"][0][0] == ["Name", "Value"]
    assert data["tables"][0][1] == ["alpha", "1"]

    assert any(lst["type"] == "ul" and lst["items"] == ["One", "Two"] for lst in data["lists"])
    assert any(lst["type"] == "ol" and "First" in lst["items"] for lst in data["lists"])


async def test_is_valid_http_url() -> None:
    assert is_valid_http_url("https://example.com/a")
    assert is_valid_http_url("http://example.com")
    assert not is_valid_http_url("ftp://example.com")
    assert not is_valid_http_url("/relative")
    assert not is_valid_http_url("not a url")


async def test_fetch_and_parse_integration() -> None:
    crawler = AsyncCrawler(
        max_concurrent=2,
        respect_robots=False,
        requests_per_second=100,
        min_delay=0,
    )

    async def fake_detailed(url: str) -> FetchResult:
        return FetchResult(
            url=url,
            status=FetchStatus.SUCCESS,
            content=SAMPLE_HTML,
            status_code=200,
        )

    with patch.object(crawler, "fetch_url_detailed", side_effect=fake_detailed):
        page = await crawler.fetch_and_parse("https://example.com/")

    assert page["title"] == "Sample Page"
    assert page["links_count"] >= 2
    assert page["error"] is None
    await crawler.close()


async def test_fetch_and_parse_on_fetch_error() -> None:
    crawler = AsyncCrawler(
        max_concurrent=1,
        respect_robots=False,
        requests_per_second=100,
        min_delay=0,
    )

    async def fake_detailed(url: str) -> FetchResult:
        return FetchResult(
            url=url,
            status=FetchStatus.HTTP_ERROR,
            status_code=404,
            error="HTTP 404",
        )

    with patch.object(crawler, "fetch_url_detailed", side_effect=fake_detailed):
        page = await crawler.fetch_and_parse("https://example.com/missing")

    assert page["error"] == "HTTP 404"
    assert page["title"] == ""
    assert page["links"] == []
    await crawler.close()


@pytest.mark.network
async def test_fetch_and_parse_example_com() -> None:
    async with AsyncCrawler(
        max_concurrent=2,
        respect_robots=False,
        requests_per_second=20,
        min_delay=0,
    ) as crawler:
        page = await crawler.fetch_and_parse("https://example.com")

    assert page.get("error") is None
    assert "Example" in (page.get("title") or "")
    assert page["text_length"] > 0
