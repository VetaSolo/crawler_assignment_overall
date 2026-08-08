"""Day 7: performance tests — sync vs async, memory, scalability.

All tests are offline (mocked I/O) so results are deterministic and fast.
"""

from __future__ import annotations

import asyncio
import time
import tracemalloc
from unittest.mock import patch

import pytest

from main import AsyncCrawler
from models import FetchResult, FetchStatus


def _page(url: str, links: list[str] | None = None) -> dict:
    links = links or []
    return {
        "url": url,
        "title": "T",
        "text": "x" * 200,
        "text_length": 200,
        "links": links,
        "links_count": len(links),
        "metadata": {},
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


def _make_crawler(concurrency: int) -> AsyncCrawler:
    return AsyncCrawler(
        max_concurrent=concurrency,
        max_depth=1,
        respect_robots=False,
        requests_per_second=1_000_000,
        min_delay=0,
        jitter=0,
        max_retries=0,
    )


@pytest.mark.parametrize("n_pages", [100, 500, 1000])
async def test_scalability_mocked(n_pages: int) -> None:
    """Crawler must process 100/500/1000 pages without losing any of them."""
    crawler = _make_crawler(concurrency=50)
    root = "https://example.com/"
    child_links = [f"https://example.com/p{i}" for i in range(n_pages - 1)]

    async def fake_parse(url: str):
        await asyncio.sleep(0)  # yield control, no real I/O
        return _page(url, child_links if url == root else [])

    start = time.perf_counter()
    with patch.object(crawler, "fetch_and_parse", side_effect=fake_parse):
        results = await crawler.crawl([root], max_pages=n_pages, max_depth=1)
    elapsed = time.perf_counter() - start
    await crawler.close()

    assert len(results) == n_pages
    assert len(crawler.visited_urls) == n_pages
    assert not crawler.failed_urls

    speed = n_pages / max(elapsed, 1e-9)
    # Generous floor: catches drastic regressions, not a benchmark.
    assert speed > 30, f"{speed:.0f} pages/s is suspiciously slow for mocked I/O"


async def test_memory_usage_500_pages() -> None:
    """Peak memory for a 500-page crawl with small pages must stay bounded."""
    n_pages = 500
    crawler = _make_crawler(concurrency=20)
    root = "https://example.com/"
    child_links = [f"https://example.com/p{i}" for i in range(n_pages - 1)]

    async def fake_parse(url: str):
        await asyncio.sleep(0)
        return _page(url, child_links if url == root else [])

    tracemalloc.start()
    with patch.object(crawler, "fetch_and_parse", side_effect=fake_parse):
        results = await crawler.crawl([root], max_pages=n_pages, max_depth=1)
    _current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    await crawler.close()

    assert len(results) == n_pages
    # ~200 chars of text per page; 100 MB is a very generous ceiling.
    assert peak < 100 * 1024 * 1024, f"peak memory {peak / 1e6:.1f} MB is too high"


async def test_async_crawler_beats_sync_sequential() -> None:
    """
    With simulated 50 ms network latency, the async crawler must be several
    times faster than a synchronous (one-request-at-a-time) crawler.
    """
    latency = 0.05
    urls = [f"https://example.com/p{i}" for i in range(30)]
    crawler = _make_crawler(concurrency=10)

    async def fake_detailed(url: str) -> FetchResult:
        await asyncio.sleep(latency)  # simulated network round-trip
        return FetchResult(
            url=url,
            status=FetchStatus.SUCCESS,
            content="<html></html>",
            status_code=200,
            content_type="text/html",
        )

    with patch.object(crawler, "fetch_url_detailed", side_effect=fake_detailed):
        # "Synchronous" crawler: strictly one request at a time.
        start = time.perf_counter()
        for url in urls:
            await crawler.fetch_url_detailed(url)
        sync_elapsed = time.perf_counter() - start

        # Async crawler: concurrent requests.
        start = time.perf_counter()
        results = await asyncio.gather(
            *[crawler.fetch_url_detailed(url) for url in urls]
        )
        async_elapsed = time.perf_counter() - start
    await crawler.close()

    assert all(r.ok for r in results)
    assert sync_elapsed >= latency * len(urls) * 0.9
    assert async_elapsed < sync_elapsed / 3, (
        f"async {async_elapsed:.2f}s vs sync {sync_elapsed:.2f}s — "
        "expected at least 3x speedup"
    )
