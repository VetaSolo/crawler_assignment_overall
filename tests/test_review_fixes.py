"""Regression tests for review fixes: max_pages, storage locks, APIs, save_path."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from main import (
    AsyncCrawler,
    CSVStorage,
    JSONStorage,
    RobotsParser,
    SitemapParser,
    SQLiteStorage,
    standardize_record,
)


async def test_max_pages_respected_with_high_concurrency() -> None:
    crawler = AsyncCrawler(
        max_concurrent=5,
        max_depth=2,
        same_domain_only=True,
        respect_robots=False,
        requests_per_second=100,
        min_delay=0,
        jitter=0,
        max_retries=0,
    )

    async def fake_parse(url: str):
        await asyncio.sleep(0.01)
        return {
            "url": url,
            "title": "T",
            "text": "body",
            "text_length": 4,
            "links": [
                "https://example.com/a",
                "https://example.com/b",
                "https://example.com/c",
                "https://example.com/d",
                "https://example.com/e",
            ],
            "links_count": 5,
            "metadata": {},
            "images": [],
            "images_count": 0,
            "headings": [],
            "tables": [],
            "lists": [],
            "warnings": [],
            "error": None,
            "status_code": 200,
        }

    with patch.object(crawler, "fetch_and_parse", side_effect=fake_parse):
        results = await crawler.crawl(
            start_urls=["https://example.com/"],
            max_pages=1,
            max_depth=2,
            same_domain_only=True,
        )

    await crawler.close()
    assert len(results) <= 1
    assert crawler._pages_reserved == 1
    assert len(crawler.visited_urls) == 1


async def test_json_storage_concurrent_saves_no_loss(tmp_path: Path) -> None:
    store = JSONStorage(tmp_path / "pages.jsonl")
    store._buffer_size = 5

    async def writer(i: int) -> None:
        await store.save(
            {
                "url": f"https://example.com/{i}",
                "title": f"T{i}",
                "text": f"text-{i}",
                "links": [],
                "metadata": {},
                "status_code": 200,
            }
        )

    await asyncio.gather(*[writer(i) for i in range(20)])
    await store.close()
    rows = await store.load_all()
    assert len(rows) == 20
    urls = {r["url"] for r in rows}
    assert len(urls) == 20


async def test_sqlite_storage_concurrent_saves(tmp_path: Path) -> None:
    store = SQLiteStorage(tmp_path / "c.db", batch_size=3)
    await store.init_db()

    async def writer(i: int) -> None:
        await store.save(
            {
                "url": f"https://example.com/{i}",
                "title": f"T{i}",
                "text": "x",
                "links": ["https://example.com/a"],
                "metadata": {"k": i},
                "status_code": 200,
            }
        )

    await asyncio.gather(*[writer(i) for i in range(15)])
    await store.close()
    assert await store.count() == 15


async def test_robots_fetch_signature_without_session() -> None:
    """Public API: fetch_robots(base_url) must work without a session arg."""
    rp = RobotsParser(user_agent="Bot")

    class FakeResp:
        status = 200

        async def text(self):
            return "User-agent: *\nDisallow: /private\n"

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

    class FakeSession:
        closed = False

        def get(self, url):
            return FakeResp()

        async def close(self):
            self.closed = True

    fake = FakeSession()
    with patch("main.aiohttp.ClientSession", return_value=fake):
        data = await rp.fetch_robots("https://example.com")

    assert data["domain"] == "example.com"
    assert data["ok"] is True
    assert fake.closed is True
    assert not rp.can_fetch("https://example.com/private")


async def test_sitemap_fetch_signature_without_session() -> None:
    parser = SitemapParser()
    xml = """<?xml version="1.0"?>
    <urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
      <url><loc>https://example.com/page</loc></url>
    </urlset>
    """

    class FakeResp:
        status = 200

        async def text(self):
            return xml

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

    class FakeSession:
        closed = False

        def get(self, url):
            return FakeResp()

        async def close(self):
            self.closed = True

    fake = FakeSession()
    with patch("main.aiohttp.ClientSession", return_value=fake):
        urls = await parser.fetch_sitemap("https://example.com/sitemap.xml")

    assert "https://example.com/page" in urls
    assert fake.closed is True


async def test_save_path_writes_full_standardized_pages(tmp_path: Path) -> None:
    out = tmp_path / "results.json"
    crawler = AsyncCrawler(
        max_concurrent=1,
        respect_robots=False,
        requests_per_second=100,
        min_delay=0,
        max_retries=0,
        max_depth=0,
    )

    async def fake_parse(url: str):
        return {
            "url": url,
            "title": "Example",
            "text": "full page text",
            "text_length": 14,
            "links": ["https://example.com/a"],
            "links_count": 1,
            "metadata": {"description": "demo"},
            "images": [],
            "images_count": 0,
            "headings": [],
            "tables": [],
            "lists": [],
            "warnings": [],
            "error": None,
            "status_code": 200,
            "content_type": "text/html",
        }

    with patch.object(crawler, "fetch_and_parse", side_effect=fake_parse):
        await crawler.crawl(
            start_urls=["https://example.com/"],
            max_pages=1,
            max_depth=0,
            save_path=out,
        )
    await crawler.close()

    payload = json.loads(out.read_text(encoding="utf-8"))
    assert payload["count"] == 1
    page = payload["pages"][0]
    for key in (
        "url",
        "title",
        "text",
        "links",
        "metadata",
        "crawled_at",
        "status_code",
        "content_type",
    ):
        assert key in page
    assert page["text"] == "full page text"
    assert page["links"] == ["https://example.com/a"]
    assert page["metadata"]["description"] == "demo"
    assert page["status_code"] == 200
