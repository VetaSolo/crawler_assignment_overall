"""Day 4 tests: rate limiting and robots.txt."""

from __future__ import annotations

import asyncio
import time
from unittest.mock import patch

import pytest

from main import AsyncCrawler
from models import FetchResult, FetchStatus
from main import RateLimiter
from main import RobotsParser


pytestmark = pytest.mark.asyncio


ROBOTS_TXT = """
User-agent: *
Disallow: /private
Disallow: /admin
Crawl-delay: 1

User-agent: AsyncCrawlerBot
Disallow: /bot-only-blocked
Crawl-delay: 2
"""


async def test_rate_limiter_single_domain_spacing() -> None:
    limiter = RateLimiter(requests_per_second=5.0, per_domain=True, min_delay=0.05, jitter=0)
    start = time.monotonic()
    for _ in range(3):
        await limiter.acquire("example.com")
    elapsed = time.monotonic() - start
    # 3 acquires with ~0.2s interval (1/5) → at least ~0.4s between first and third gap
    assert elapsed >= 0.35
    stats = limiter.get_stats()
    assert stats["acquisitions"] == 3
    assert stats["total_waits"] >= 1


async def test_rate_limiter_independent_domains() -> None:
    limiter = RateLimiter(requests_per_second=2.0, per_domain=True, min_delay=0.2, jitter=0)

    async def hit(domain: str) -> float:
        t0 = time.monotonic()
        await limiter.acquire(domain)
        await limiter.acquire(domain)
        return time.monotonic() - t0

    # Two domains in parallel should not serialize fully.
    d1, d2 = await asyncio.gather(hit("a.test"), hit("b.test"))
    # Each domain alone needs >= 0.2s between 2 acquires; parallel wall time ~ similar to one domain.
    assert max(d1, d2) < (d1 + d2) * 0.9


async def test_robots_parse_and_block() -> None:
    rp = RobotsParser(user_agent="AsyncCrawlerBot/1.0")
    rp.load_rules("example.com", ROBOTS_TXT)

    assert rp.can_fetch("https://example.com/", "AsyncCrawlerBot/1.0")
    assert not rp.can_fetch("https://example.com/private", "*")
    assert not rp.can_fetch("https://example.com/bot-only-blocked", "AsyncCrawlerBot/1.0")
    assert rp.can_fetch("https://example.com/bot-only-blocked", "OtherBot/1.0")
    assert rp.get_crawl_delay("https://example.com/", "AsyncCrawlerBot/1.0") == 2.0
    assert rp.blocked_count >= 1


async def test_fetch_blocks_disallowed_url() -> None:
    crawler = AsyncCrawler(
        max_concurrent=1,
        respect_robots=True,
        requests_per_second=50,
        min_delay=0,
        jitter=0,
        user_agent="AsyncCrawlerBot/1.0",
        max_retries=0,
    )
    crawler.robots.load_rules("example.com", ROBOTS_TXT)
    result = await crawler.fetch_url_detailed("https://example.com/bot-only-blocked")
    assert not result.ok
    assert "robots.txt" in (result.error or "")
    await crawler.close()


async def test_backoff_increases_domain_delay() -> None:
    limiter = RateLimiter(requests_per_second=100, per_domain=True, min_delay=0, jitter=0)
    await limiter.acquire("x.test")
    limiter.record_backoff("x.test", 0.2)
    t0 = time.monotonic()
    await limiter.acquire("x.test")
    assert time.monotonic() - t0 >= 0.15


async def test_delays_applied_before_request() -> None:
    crawler = AsyncCrawler(
        max_concurrent=1,
        respect_robots=False,
        requests_per_second=5,
        min_delay=0.1,
        jitter=0,
        max_retries=0,
    )

    calls: list[float] = []

    real_get = None

    class FakeResp:
        status = 200
        reason = "OK"
        request_info = None
        history = ()
        headers = {}

        async def text(self):
            return "<html><title>T</title></html>"

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    def fake_get(url, **kwargs):
        calls.append(time.monotonic())
        return FakeResp()

    session = await crawler._ensure_session()  # lazy session: create explicitly
    with patch.object(session, "get", side_effect=fake_get):
        await crawler.fetch_url_detailed("https://example.com/1")
        await crawler.fetch_url_detailed("https://example.com/2")

    await crawler.close()
    assert len(calls) == 2
    assert calls[1] - calls[0] >= 0.08
