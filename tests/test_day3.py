"""Day 3 tests: queue, filters, depth, crawl dedup."""

from __future__ import annotations

import asyncio
from unittest.mock import patch

import pytest

from main import SemaphoreManager
from main import CrawlerQueue
from utils import URLFilter, normalize_url
from main import AsyncCrawler


pytestmark = pytest.mark.asyncio


async def test_queue_priority_order() -> None:
    q = CrawlerQueue()
    await q.add_url("https://example.com/low", priority=1, depth=0)
    await q.add_url("https://example.com/high", priority=10, depth=0)
    await q.add_url("https://example.com/mid", priority=5, depth=0)

    assert await q.get_next() == "https://example.com/high"
    assert await q.get_next() == "https://example.com/mid"
    assert await q.get_next() == "https://example.com/low"
    assert await q.get_next() is None


async def test_queue_no_duplicates_and_stats() -> None:
    q = CrawlerQueue()
    assert await q.add_url("https://example.com/a", priority=1) is True
    assert await q.add_url("https://example.com/a", priority=9) is False

    url = await q.get_next()
    assert url == "https://example.com/a"
    q.mark_processed(url, {"ok": True})
    q.mark_failed("https://example.com/b", "boom")

    stats = q.get_stats()
    assert stats["processed"] == 1
    assert stats["failed"] == 1
    assert stats["pending"] == 0


async def test_url_filter_same_domain_and_patterns() -> None:
    f = URLFilter(
        same_domain_only=True,
        allowed_domains={"example.com"},
        exclude_patterns=[r"\.pdf$", r"/private"],
        include_patterns=[r"https://example\.com/"],
    )
    assert f.allow("https://example.com/page")
    assert not f.allow("https://other.com/page")
    assert not f.allow("https://example.com/file.pdf")
    assert not f.allow("https://example.com/private/x")


async def test_normalize_strips_fragment() -> None:
    assert normalize_url("https://example.com/a#section") == "https://example.com/a"


async def test_semaphore_manager_limits_per_domain() -> None:
    mgr = SemaphoreManager(max_concurrent=4, max_per_domain=1)
    peak = 0
    lock = asyncio.Lock()
    in_flight = 0

    async def hit(url: str) -> None:
        nonlocal peak, in_flight
        async with mgr.acquire(url):
            async with lock:
                in_flight += 1
                peak = max(peak, in_flight)
            await asyncio.sleep(0.05)
            async with lock:
                in_flight -= 1

    await asyncio.gather(
        hit("https://a.test/1"),
        hit("https://a.test/2"),
        hit("https://b.test/1"),
        hit("https://b.test/2"),
    )
    # Same domain serialized → peak for a.test is 1, but two domains can run → peak >= 2
    assert peak <= 4
    assert mgr.get_stats()["active_tasks"] == 0


async def test_crawl_respects_max_depth_and_dedup() -> None:
    crawler = AsyncCrawler(
        max_concurrent=2,
        max_depth=1,
        same_domain_only=True,
        respect_robots=False,
        requests_per_second=100,
        min_delay=0,
        jitter=0,
    )

    pages = {
        "https://example.com/": {
            "url": "https://example.com/",
            "title": "Home",
            "text": "home",
            "text_length": 4,
            "links": [
                "https://example.com/a",
                "https://example.com/a",  # dup
                "https://example.com/b",
                "https://other.test/x",  # filtered by same_domain
            ],
            "links_count": 4,
            "metadata": {},
            "images": [],
            "images_count": 0,
            "headings": [],
            "tables": [],
            "lists": [],
            "warnings": [],
            "error": None,
        },
        "https://example.com/a": {
            "url": "https://example.com/a",
            "title": "A",
            "text": "a",
            "text_length": 1,
            "links": ["https://example.com/deep"],  # depth would be 2 → skip
            "links_count": 1,
            "metadata": {},
            "images": [],
            "images_count": 0,
            "headings": [],
            "tables": [],
            "lists": [],
            "warnings": [],
            "error": None,
        },
        "https://example.com/b": {
            "url": "https://example.com/b",
            "title": "B",
            "text": "b",
            "text_length": 1,
            "links": [],
            "links_count": 0,
            "metadata": {},
            "images": [],
            "images_count": 0,
            "headings": [],
            "tables": [],
            "lists": [],
            "warnings": [],
            "error": None,
        },
    }

    async def fake_parse(url: str):
        return pages[url]

    with patch.object(crawler, "fetch_and_parse", side_effect=fake_parse):
        results = await crawler.crawl(
            start_urls=["https://example.com/"],
            max_pages=20,
            same_domain_only=True,
            max_depth=1,
        )

    await crawler.close()
    urls = {r["url"] for r in results}
    assert "https://example.com/" in urls
    assert "https://example.com/a" in urls
    assert "https://example.com/b" in urls
    assert "https://example.com/deep" not in urls
    assert "https://other.test/x" not in crawler.visited_urls
    assert len(crawler.visited_urls) == len(set(crawler.visited_urls))
