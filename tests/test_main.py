"""
Day 1 tests for AsyncCrawler.

Network-dependent tests are marked and can be skipped offline with:
    pytest -m "not network"
"""

from __future__ import annotations

import asyncio
from unittest.mock import patch

import pytest

from main import AsyncCrawler, fetch_sequential
from models import FetchResult, FetchStatus


pytestmark = pytest.mark.asyncio


async def skip_if_httpbin_down() -> None:
    async with AsyncCrawler(
        max_concurrent=1,
        respect_robots=False,
        requests_per_second=50,
        min_delay=0,
        jitter=0,
        total_timeout=10.0,
    ) as crawler:
        probe = await crawler.fetch_url_detailed("https://httpbin.org/status/200")
    if not probe.ok or probe.status_code != 200:
        pytest.skip(f"httpbin unavailable (status={probe.status_code}, err={probe.error})")


@pytest.fixture
async def crawler():
    c = AsyncCrawler(
        max_concurrent=3,
        connect_timeout=3.0,
        read_timeout=5.0,
        total_timeout=10.0,
        respect_robots=False,
        requests_per_second=20,
        min_delay=0,
        jitter=0,
        max_retries=0,
    )
    try:
        yield c
    finally:
        await c.close()


@pytest.mark.network
async def test_fetch_valid_url(crawler: AsyncCrawler) -> None:
    result = await crawler.fetch_url_detailed("https://example.com")
    assert result.ok
    assert result.content
    assert "Example Domain" in result.content
    assert result.status_code == 200


@pytest.mark.network
async def test_fetch_nonexistent_host(crawler: AsyncCrawler) -> None:
    result = await crawler.fetch_url_detailed("https://invalid.invalid.tld.test")
    assert not result.ok
    assert result.status in {
        FetchStatus.CLIENT_ERROR,
        FetchStatus.TIMEOUT,
        FetchStatus.UNKNOWN_ERROR,
    }


@pytest.mark.network
async def test_http_error_404(crawler: AsyncCrawler) -> None:
    await skip_if_httpbin_down()
    result = await crawler.fetch_url_detailed("https://httpbin.org/status/404")
    assert not result.ok
    assert result.status == FetchStatus.HTTP_ERROR
    if result.status_code == 503:
        pytest.skip("httpbin returned 503 instead of 404")
    assert result.status_code == 404


@pytest.mark.network
async def test_timeout(crawler: AsyncCrawler) -> None:
    await skip_if_httpbin_down()
    slow = AsyncCrawler(
        max_concurrent=1,
        connect_timeout=1.0,
        read_timeout=1.0,
        total_timeout=1.5,
        respect_robots=False,
        requests_per_second=50,
        min_delay=0,
        jitter=0,
        max_retries=0,
    )
    try:
        result = await slow.fetch_url_detailed("https://httpbin.org/delay/5")
        assert result.status == FetchStatus.TIMEOUT
    finally:
        await slow.close()


async def test_parallel_faster_than_sequential_mocked() -> None:
    """Prove concurrency benefit without relying on flaky public delay endpoints."""
    urls = ["https://a.test/1", "https://a.test/2", "https://a.test/3"]
    crawler = AsyncCrawler(
        max_concurrent=3,
        respect_robots=False,
        requests_per_second=100,
        min_delay=0,
        jitter=0,
    )

    async def slow_fetch(url: str) -> FetchResult:
        async with crawler.semaphores.acquire(url):
            await asyncio.sleep(0.15)
            return FetchResult(url=url, status=FetchStatus.SUCCESS, content="ok", status_code=200)

    with patch.object(crawler, "fetch_url_detailed", side_effect=slow_fetch):
        # Re-implement gather paths against the patched method via public APIs:
        # fetch_urls_detailed and fetch_sequential call fetch_url_detailed.
        seq = await fetch_sequential(crawler, urls)
        par = await crawler.fetch_urls_detailed(urls)

    await crawler.close()
    assert seq.success == len(urls)
    assert par.success == len(urls)
    assert par.elapsed_seconds < seq.elapsed_seconds * 0.75


@pytest.mark.network
async def test_parallel_not_slower_than_sequential_httpbin() -> None:
    """Network smoke check: parallel should not be slower than sequential."""
    await skip_if_httpbin_down()
    urls = [
        "https://httpbin.org/delay/1",
        "https://httpbin.org/delay/1",
        "https://httpbin.org/delay/1",
    ]
    async with AsyncCrawler(
        max_concurrent=3,
        respect_robots=False,
        requests_per_second=50,
        min_delay=0,
        jitter=0,
        max_retries=0,
    ) as crawler:
        seq = await fetch_sequential(crawler, urls)
        par = await crawler.fetch_urls_detailed(urls)

    if seq.success < len(urls) or par.success < len(urls):
        pytest.skip("httpbin dropped/timed out some requests — external flakiness")
    # httpbin often rate-limits; only require parallel <= sequential (+ small slack).
    assert par.elapsed_seconds <= seq.elapsed_seconds * 1.05


async def test_fetch_urls_maps_bodies() -> None:
    """Unit test with mocked session — no real network."""
    crawler = AsyncCrawler(
        max_concurrent=2,
        respect_robots=False,
        requests_per_second=100,
        min_delay=0,
    )

    async def fake_detailed(url: str):
        from models import FetchResult

        return FetchResult(url=url, status=FetchStatus.SUCCESS, content=f"body:{url}", status_code=200)

    with patch.object(crawler, "fetch_url_detailed", side_effect=fake_detailed):
        results = await crawler.fetch_urls(["https://a.test", "https://b.test"])

    assert results == {
        "https://a.test": "body:https://a.test",
        "https://b.test": "body:https://b.test",
    }
    await crawler.close()


async def test_concurrency_limit_respected() -> None:
    """Ensure semaphore keeps concurrent in-flight fetches ≤ max_concurrent."""
    max_concurrent = 2
    in_flight = 0
    peak = 0
    lock = asyncio.Lock()

    crawler = AsyncCrawler(
        max_concurrent=max_concurrent,
        respect_robots=False,
        requests_per_second=100,
        min_delay=0,
        jitter=0,
    )

    async def worker(_: int) -> None:
        nonlocal in_flight, peak
        async with crawler.semaphores.acquire("https://example.com/x"):
            async with lock:
                in_flight += 1
                peak = max(peak, in_flight)
            await asyncio.sleep(0.08)
            async with lock:
                in_flight -= 1

    await asyncio.gather(*[worker(i) for i in range(6)])
    await crawler.close()
    assert peak <= max_concurrent


async def test_close_is_idempotent() -> None:
    crawler = AsyncCrawler(max_concurrent=1, respect_robots=False, requests_per_second=100, min_delay=0)
    await crawler.close()
    await crawler.close()
