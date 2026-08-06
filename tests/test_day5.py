"""Day 5 tests: retries, classification, backoff, circuit breaker."""

from __future__ import annotations

import asyncio
from unittest.mock import patch

import pytest

from models import PermanentError, TransientError
from main import AsyncCrawler
from models import FetchResult, FetchStatus
from main import (
    CircuitBreaker,
    RetryStrategy,
    classify_fetch_result,
    classify_http_status,
)


def test_classify_http_statuses() -> None:
    assert isinstance(classify_http_status(429, "x"), TransientError)
    assert isinstance(classify_http_status(503, "x"), TransientError)
    assert isinstance(classify_http_status(500, "x"), TransientError)
    assert isinstance(classify_http_status(404, "x"), PermanentError)
    assert isinstance(classify_http_status(403, "x"), PermanentError)
    assert isinstance(classify_http_status(401, "x"), PermanentError)


def test_classify_fetch_result_timeout() -> None:
    result = FetchResult(url="https://a.test", status=FetchStatus.TIMEOUT, error="TimeoutError")
    err = classify_fetch_result(result)
    assert isinstance(err, TransientError)


async def test_retry_on_transient_then_success() -> None:
    strategy = RetryStrategy(max_retries=3, backoff_factor=2.0, base_delay=0.01)
    calls = {"n": 0}

    async def flaky(*, attempt: int = 0) -> str:
        calls["n"] += 1
        if calls["n"] < 3:
            raise TransientError("temporary", url="https://a.test", status_code=503)
        return "ok"

    result = await strategy.execute_with_retry(flaky)
    assert result == "ok"
    assert calls["n"] == 3
    assert strategy.stats.successful_retries == 1


async def test_no_retry_on_permanent() -> None:
    strategy = RetryStrategy(max_retries=5, base_delay=0.01)
    calls = {"n": 0}

    async def always_404() -> FetchResult:
        calls["n"] += 1
        return FetchResult(
            url="https://a.test/missing",
            status=FetchStatus.HTTP_ERROR,
            status_code=404,
            error="HTTP 404",
        )

    result = await strategy.execute_with_retry(always_404)
    assert not result.ok
    assert result.status_code == 404
    assert calls["n"] == 1


async def test_retry_on_503_fetch_result() -> None:
    strategy = RetryStrategy(max_retries=2, base_delay=0.01, backoff_factor=2.0)
    calls = {"n": 0}

    async def sometimes_503(*, attempt: int = 0) -> FetchResult:
        calls["n"] += 1
        if calls["n"] == 1:
            return FetchResult(
                url="https://a.test",
                status=FetchStatus.HTTP_ERROR,
                status_code=503,
                error="HTTP 503",
            )
        return FetchResult(
            url="https://a.test",
            status=FetchStatus.SUCCESS,
            content="body",
            status_code=200,
        )

    result = await strategy.execute_with_retry(sometimes_503)
    assert result.ok
    assert calls["n"] == 2


async def test_exponential_backoff_timing() -> None:
    strategy = RetryStrategy(max_retries=2, base_delay=0.05, backoff_factor=2.0, max_delay=10)
    waits: list[float] = []

    async def always_fail(*, attempt: int = 0) -> FetchResult:
        return FetchResult(
            url="https://a.test",
            status=FetchStatus.TIMEOUT,
            error="TimeoutError",
        )

    real_sleep = asyncio.sleep

    async def track_sleep(delay: float):
        waits.append(delay)
        await real_sleep(0)

    with patch("main.asyncio.sleep", side_effect=track_sleep):
        await strategy.execute_with_retry(always_fail)

    assert len(waits) == 2
    assert waits[0] == pytest.approx(0.05, rel=0.01)
    assert waits[1] == pytest.approx(0.10, rel=0.01)


async def test_crawler_retries_timeout() -> None:
    crawler = AsyncCrawler(
        max_concurrent=1,
        respect_robots=False,
        requests_per_second=100,
        min_delay=0,
        jitter=0,
        max_retries=2,
        retry_strategy=RetryStrategy(max_retries=2, base_delay=0.01),
    )
    calls = {"n": 0}

    async def fake_once(url: str, *, attempt: int = 0) -> FetchResult:
        calls["n"] += 1
        if calls["n"] < 2:
            return FetchResult(url=url, status=FetchStatus.TIMEOUT, error="TimeoutError")
        return FetchResult(url=url, status=FetchStatus.SUCCESS, content="ok", status_code=200)

    with patch.object(crawler, "_fetch_once", side_effect=fake_once):
        result = await crawler.fetch_url_detailed("https://example.com/")

    await crawler.close()
    assert result.ok
    assert calls["n"] == 2


async def test_crawler_no_retry_404() -> None:
    crawler = AsyncCrawler(
        max_concurrent=1,
        respect_robots=False,
        requests_per_second=100,
        min_delay=0,
        max_retries=3,
    )
    calls = {"n": 0}

    async def fake_once(url: str, *, attempt: int = 0) -> FetchResult:
        calls["n"] += 1
        return FetchResult(
            url=url,
            status=FetchStatus.HTTP_ERROR,
            status_code=404,
            error="HTTP 404",
        )

    with patch.object(crawler, "_fetch_once", side_effect=fake_once):
        result = await crawler.fetch_url_detailed("https://example.com/missing")

    await crawler.close()
    assert not result.ok
    assert result.status_code == 404
    assert calls["n"] == 1


async def test_error_stats_populated() -> None:
    strategy = RetryStrategy(max_retries=1, base_delay=0.01)

    async def fail() -> FetchResult:
        return FetchResult(
            url="https://a.test/x",
            status=FetchStatus.HTTP_ERROR,
            status_code=404,
            error="HTTP 404",
        )

    await strategy.execute_with_retry(fail)
    stats = strategy.stats.get_stats()
    assert stats["by_type"].get("PermanentError", 0) >= 1
    assert "https://a.test/x" in stats["permanent_urls"]


async def test_circuit_breaker_opens_and_recovers() -> None:
    cb = CircuitBreaker(failure_threshold=2, recovery_timeout=0.05)
    assert cb.allow("x.test")
    cb.record_failure("x.test")
    assert cb.allow("x.test")
    cb.record_failure("x.test")
    assert not cb.allow("x.test")
    await asyncio.sleep(0.06)
    assert cb.allow("x.test")
    cb.record_success("x.test")
    assert cb.allow("x.test")
