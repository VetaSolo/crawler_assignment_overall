"""
Async web crawler — consolidated entry (Days 1–7).

Contains: queue, concurrency, rate limit, robots, retry, parser, storage,
sitemap, stats, AsyncCrawler, AdvancedCrawler, CLI helpers.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import heapq
import inspect
import io
import itertools
import json
import random
import time
import xml.etree.ElementTree as ET
from abc import ABC, abstractmethod
from collections import Counter, defaultdict
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Optional,
    Sequence,
    Type,
    TypeVar,
)
from urllib.parse import urljoin, urlparse
from urllib.robotparser import RobotFileParser

import aiofiles
import aiohttp
import aiosqlite
from bs4 import BeautifulSoup, Tag

from models import (
    CrawlStats,
    CrawlerError,
    FetchResult,
    FetchStatus,
    NetworkError,
    ParsedPage,
    PermanentError,
    TransientError,
)
from utils import (
    DEFAULT_CONFIG,
    URLFilter,
    domain_of,
    format_progress,
    is_valid_http_url,
    load_config,
    normalize_url,
    read_config_file,
    setup_logging,
    timer,
)

logger = setup_logging()

DEFAULT_USER_AGENTS = [
    "AsyncCrawlerBot/1.0 (+https://example.local/bot)",
    "Mozilla/5.0 (compatible; AsyncCrawlerBot/1.0)",
]


def _robots_agent_name(user_agent: str) -> str:
    """RobotFileParser matches on the product token before ``/``."""
    return user_agent.split("/", 1)[0].strip()


# --- crawler_queue ---
import asyncio
import heapq
import itertools
from dataclasses import dataclass, field
from typing import Optional


@dataclass(order=True)
class _QueueItem:
    """Internal heap item: higher priority comes first."""

    sort_key: tuple
    url: str = field(compare=False)
    depth: int = field(compare=False)
    priority: int = field(compare=False)


class CrawlerQueue:
    """
    Async priority queue of crawl targets.

    Higher ``priority`` values are returned first. Depth is tracked per URL.
    """

    def __init__(self) -> None:
        self._heap: list[_QueueItem] = []
        self._counter = itertools.count()
        self._pending: set[str] = set()
        # Event-based signalling lets add_url stay synchronous (per the spec)
        # while async consumers can still block in get_next(wait=True).
        self._new_items = asyncio.Event()

        self.processed: dict[str, dict] = {}
        self.failed: dict[str, str] = {}
        self.url_depth: dict[str, int] = {}

    def add_url(self, url: str, priority: int = 0, depth: int = 0) -> bool:
        """
        Enqueue ``url`` if it is not already pending/processed/failed.

        Returns True if the URL was newly added.
        """
        if url in self._pending or url in self.processed or url in self.failed:
            return False
        item = _QueueItem(
            sort_key=(-priority, next(self._counter)),
            url=url,
            depth=depth,
            priority=priority,
        )
        heapq.heappush(self._heap, item)
        self._pending.add(url)
        self.url_depth[url] = depth
        self._new_items.set()
        return True

    # Backward-compatible alias: add_url itself is synchronous now.
    add_url_sync = add_url

    async def get_next(self, *, wait: bool = False, timeout: float | None = None) -> Optional[str]:
        """Pop the next URL. If ``wait`` is True, block until an item appears (or timeout)."""
        if wait and not self._heap:
            loop = asyncio.get_running_loop()
            deadline = None if timeout is None else loop.time() + timeout
            while not self._heap:
                self._new_items.clear()
                remaining = None if deadline is None else deadline - loop.time()
                if remaining is not None and remaining <= 0:
                    return None
                try:
                    if remaining is None:
                        await self._new_items.wait()
                    else:
                        await asyncio.wait_for(self._new_items.wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    return None
        if not self._heap:
            return None
        item = heapq.heappop(self._heap)
        self._pending.discard(item.url)
        return item.url

    def mark_processed(self, url: str, result: Optional[dict] = None) -> None:
        self._pending.discard(url)
        self.processed[url] = result or {}
        self.failed.pop(url, None)

    def mark_failed(self, url: str, error: str) -> None:
        self._pending.discard(url)
        self.failed[url] = error

    def get_depth(self, url: str) -> int:
        return self.url_depth.get(url, 0)

    def pending_count(self) -> int:
        return len(self._heap)

    def get_stats(self) -> dict:
        return {
            "pending": self.pending_count(),
            "processed": len(self.processed),
            "failed": len(self.failed),
            "known_depths": len(self.url_depth),
        }


# --- concurrency ---
import asyncio
from contextlib import asynccontextmanager
from typing import AsyncIterator, Optional


class SemaphoreManager:
    """
    Limit concurrency globally and per domain.

    Tracks how many tasks currently hold a permit.
    """

    def __init__(self, max_concurrent: int = 10, max_per_domain: int = 2) -> None:
        self.max_concurrent = max(1, max_concurrent)
        self.max_per_domain = max(1, max_per_domain)
        self._global = asyncio.Semaphore(self.max_concurrent)
        self._per_domain: dict[str, asyncio.Semaphore] = {}
        self._lock = asyncio.Lock()
        self.active_tasks = 0
        self.active_by_domain: dict[str, int] = {}

    def _domain_sem(self, domain: str) -> asyncio.Semaphore:
        if domain not in self._per_domain:
            self._per_domain[domain] = asyncio.Semaphore(self.max_per_domain)
        return self._per_domain[domain]

    @asynccontextmanager
    async def acquire(self, url_or_domain: str) -> AsyncIterator[None]:
        """Acquire global + per-domain permits for a URL or bare domain."""
        domain = domain_of(url_or_domain) if "://" in url_or_domain else url_or_domain.lower()
        domain_sem = self._domain_sem(domain)

        await self._global.acquire()
        try:
            await domain_sem.acquire()
            try:
                async with self._lock:
                    self.active_tasks += 1
                    self.active_by_domain[domain] = self.active_by_domain.get(domain, 0) + 1
                yield
            finally:
                async with self._lock:
                    self.active_tasks = max(0, self.active_tasks - 1)
                    self.active_by_domain[domain] = max(
                        0, self.active_by_domain.get(domain, 1) - 1
                    )
                domain_sem.release()
        finally:
            self._global.release()

    def get_stats(self) -> dict:
        return {
            "active_tasks": self.active_tasks,
            "active_by_domain": dict(self.active_by_domain),
            "max_concurrent": self.max_concurrent,
            "max_per_domain": self.max_per_domain,
        }


# --- rate_limit ---
import asyncio
import random
import time
from collections import defaultdict
from typing import Optional


class RateLimiter:
    """
    Async rate limiter with optional per-domain spacing.

    Ensures at most ``requests_per_second`` acquisitions (per domain if enabled),
    and optionally enforces ``min_delay`` (+ jitter) between calls.
    """

    def __init__(
        self,
        requests_per_second: float = 1.0,
        *,
        per_domain: bool = True,
        min_delay: float = 0.0,
        jitter: float = 0.0,
    ) -> None:
        if requests_per_second <= 0:
            raise ValueError("requests_per_second must be > 0")
        self.requests_per_second = requests_per_second
        self.per_domain = per_domain
        self.min_delay = max(0.0, min_delay)
        self.jitter = max(0.0, jitter)
        self._interval = 1.0 / requests_per_second
        self._lock = asyncio.Lock()
        self._next_global = 0.0
        self._next_domain: dict[str, float] = defaultdict(float)
        self._domain_min_delay: dict[str, float] = {}

        self.total_waits = 0
        self.total_wait_seconds = 0.0
        self.acquisitions = 0
        self._first_acquire_at: Optional[float] = None
        self._last_acquire_at: Optional[float] = None

    def set_domain_min_delay(self, domain: str, delay: float) -> None:
        """
        Set a per-domain minimum gap (e.g. from robots Crawl-delay).

        Also pushes the domain's next allowed slot forward so the new delay
        applies to the very next request (e.g. the first page fetched right
        after robots.txt), not only to requests scheduled later.
        """
        key = domain.lower()
        delay = max(0.0, float(delay))
        self._domain_min_delay[key] = delay
        now = time.monotonic()
        if self.per_domain:
            self._next_domain[key] = max(self._next_domain[key], now + delay)
        else:
            self._next_global = max(self._next_global, now + delay)

    async def acquire(self, domain: Optional[str] = None) -> float:
        """
        Wait until a request slot is available.

        Returns the time spent waiting (seconds).
        Sleep happens **outside** the lock so other waiters can schedule.
        """
        key = (domain or "").lower() if self.per_domain else ""
        async with self._lock:
            now = time.monotonic()
            target = self._next_domain[key] if self.per_domain else self._next_global
            wait = max(0.0, target - now)

            domain_delay = self._domain_min_delay.get(key, 0.0) if self.per_domain else 0.0
            gap = max(self._interval, self.min_delay, domain_delay)
            if self.jitter:
                gap += random.uniform(0.0, self.jitter)

            reserved = max(now, target)
            next_at = reserved + gap
            if self.per_domain:
                self._next_domain[key] = next_at
            else:
                self._next_global = next_at

            if wait > 0:
                self.total_waits += 1
                self.total_wait_seconds += wait

        if wait > 0:
            await asyncio.sleep(wait)

        done = time.monotonic()
        self.acquisitions += 1
        if self._first_acquire_at is None:
            self._first_acquire_at = done
        self._last_acquire_at = done
        return wait

    def record_backoff(self, domain: Optional[str], seconds: float) -> None:
        """Push the next allowed time further (exponential backoff on errors)."""
        key = (domain or "").lower() if self.per_domain else ""
        now = time.monotonic()
        extra = max(0.0, seconds)
        if self.per_domain:
            self._next_domain[key] = max(self._next_domain[key], now + extra)
        else:
            self._next_global = max(self._next_global, now + extra)

    def get_stats(self) -> dict:
        elapsed = 0.0
        if self._first_acquire_at is not None and self._last_acquire_at is not None:
            elapsed = max(self._last_acquire_at - self._first_acquire_at, 1e-9)
        req_per_sec = (
            (self.acquisitions / elapsed) if elapsed > 0 and self.acquisitions > 1 else 0.0
        )
        avg_wait = (
            self.total_wait_seconds / self.total_waits if self.total_waits else 0.0
        )
        return {
            "acquisitions": self.acquisitions,
            "total_waits": self.total_waits,
            "total_wait_seconds": round(self.total_wait_seconds, 4),
            "avg_wait_seconds": round(avg_wait, 4),
            "observed_req_per_sec": round(req_per_sec, 4),
            "configured_req_per_sec": self.requests_per_second,
            "per_domain": self.per_domain,
            "min_delay": self.min_delay,
            "jitter": self.jitter,
        }


# --- robots ---
import logging
from typing import Optional
from urllib.parse import urljoin, urlparse
from urllib.robotparser import RobotFileParser





class RobotsParser:
    """
    Fetch / cache robots.txt per domain and answer can_fetch / crawl-delay.
    """

    def __init__(self, user_agent: str = "*") -> None:
        self.default_user_agent = user_agent
        self._parsers: dict[str, RobotFileParser] = {}
        self._raw: dict[str, str] = {}
        self._failed_domains: set[str] = set()
        self.blocked_count = 0

    @staticmethod
    def robots_url(base_url: str) -> str:
        parsed = urlparse(base_url)
        root = f"{parsed.scheme}://{parsed.netloc}"
        return urljoin(root + "/", "robots.txt")

    async def fetch_robots(self, base_url: str, session=None) -> dict:
        """
        Download robots.txt for the domain of ``base_url``.

        ``session`` is optional — if omitted, a temporary ClientSession is created.
        Returns a dict with keys: domain, url, ok, text, cached.
        """
        parsed = urlparse(base_url)
        domain = parsed.netloc.lower()
        if domain in self._parsers:
            return {
                "domain": domain,
                "url": self.robots_url(base_url),
                "ok": True,
                "text": self._raw.get(domain, ""),
                "cached": True,
            }

        robots_href = self.robots_url(base_url)
        own_session = session is None
        if own_session:
            session = aiohttp.ClientSession()
        try:
            async with session.get(robots_href) as resp:
                if resp.status >= 400:
                    # No robots or inaccessible → allow all (common polite default).
                    logger.info("robots.txt missing/unavailable for %s (%s)", domain, resp.status)
                    rp = RobotFileParser()
                    rp.parse([])
                    self._parsers[domain] = rp
                    self._raw[domain] = ""
                    return {
                        "domain": domain,
                        "url": robots_href,
                        "ok": False,
                        "text": "",
                        "cached": False,
                        "status": resp.status,
                    }
                text = await resp.text()
        except Exception as exc:  # noqa: BLE001
            logger.warning("⚠️  robots.txt fetch failed for %s: %s", domain, exc)
            self._failed_domains.add(domain)
            rp = RobotFileParser()
            rp.parse([])
            self._parsers[domain] = rp
            self._raw[domain] = ""
            return {
                "domain": domain,
                "url": robots_href,
                "ok": False,
                "text": "",
                "cached": False,
                "error": str(exc),
            }
        finally:
            if own_session and session is not None:
                await session.close()

        rp = RobotFileParser()
        rp.parse(text.splitlines())
        self._parsers[domain] = rp
        self._raw[domain] = text
        logger.info("📋 cached robots.txt for %s (%d bytes)", domain, len(text))
        return {
            "domain": domain,
            "url": robots_href,
            "ok": True,
            "text": text,
            "cached": False,
        }

    def load_rules(self, domain: str, text: str) -> None:
        """Inject robots.txt text (useful for tests)."""
        rp = RobotFileParser()
        rp.parse(text.splitlines())
        self._parsers[domain.lower()] = rp
        self._raw[domain.lower()] = text

    def can_fetch(self, url: str, user_agent: Optional[str] = None) -> bool:
        """Return True if ``user_agent`` may fetch ``url``."""
        domain = urlparse(url).netloc.lower()
        ua = user_agent or self.default_user_agent
        rp = self._parsers.get(domain)
        if rp is None:
            # Unknown / not fetched yet → allow (caller should fetch first).
            return True
        allowed = rp.can_fetch(ua, url)
        if not allowed:
            self.blocked_count += 1
            logger.info("🚫 robots.txt blocked: %s (ua=%s)", url, ua)
        return allowed

    def get_crawl_delay(self, url_or_domain: str, user_agent: Optional[str] = None) -> float:
        """Return Crawl-delay seconds for the domain, or 0 if unspecified."""
        parsed = urlparse(url_or_domain)
        domain = parsed.netloc.lower() if parsed.netloc else url_or_domain.lower()
        ua = user_agent or self.default_user_agent
        rp = self._parsers.get(domain)
        if rp is None:
            return 0.0
        delay = rp.crawl_delay(ua)
        if delay is None:
            delay = rp.crawl_delay("*")
        return float(delay) if delay is not None else 0.0

    def get_stats(self) -> dict:
        return {
            "cached_domains": len(self._parsers),
            "blocked_count": self.blocked_count,
            "failed_domains": sorted(self._failed_domains),
        }


# --- retry ---
import asyncio
import inspect
import time
from collections import defaultdict
from typing import Any, Awaitable, Callable, Optional, Sequence, Type, TypeVar

import aiohttp




T = TypeVar("T")

DEFAULT_RETRY_ON: tuple[Type[CrawlerError], ...] = (TransientError, NetworkError)


def classify_http_status(status: int, message: str = "", *, url: str = "") -> CrawlerError:
    """Map HTTP status codes to crawler errors."""
    if status == 429:
        return TransientError(f"HTTP 429: {message}", url=url, status_code=status)
    if status in {500, 502, 503, 504}:
        return TransientError(f"HTTP {status}: {message}", url=url, status_code=status)
    if status in {401, 403, 404, 410, 451}:
        return PermanentError(f"HTTP {status}: {message}", url=url, status_code=status)
    if status >= 500:
        return TransientError(f"HTTP {status}: {message}", url=url, status_code=status)
    if status >= 400:
        return PermanentError(f"HTTP {status}: {message}", url=url, status_code=status)
    return PermanentError(f"HTTP {status}: {message}", url=url, status_code=status)


def classify_exception(exc: BaseException, *, url: str = "") -> CrawlerError:
    """Map low-level exceptions to crawler errors."""
    if isinstance(exc, CrawlerError):
        return exc
    if isinstance(exc, (asyncio.TimeoutError, aiohttp.ServerTimeoutError)):
        return TransientError(f"Timeout: {exc}", url=url)
    if isinstance(exc, aiohttp.ClientResponseError):
        return classify_http_status(exc.status, exc.message or "", url=url)
    if isinstance(exc, aiohttp.ClientConnectorError):
        return NetworkError(f"{type(exc).__name__}: {exc}", url=url)
    if isinstance(exc, aiohttp.ClientError):
        return NetworkError(f"{type(exc).__name__}: {exc}", url=url)
    return TransientError(f"{type(exc).__name__}: {exc}", url=url)


def classify_fetch_result(result: FetchResult) -> Optional[CrawlerError]:
    """Build a CrawlerError from a failed FetchResult, or None if ok."""
    if result.ok:
        return None
    if result.status == FetchStatus.TIMEOUT:
        return TransientError(result.error or "Timeout", url=result.url, status_code=result.status_code)
    if result.status == FetchStatus.HTTP_ERROR and result.status_code is not None:
        return classify_http_status(result.status_code, result.error or "", url=result.url)
    if result.status == FetchStatus.CLIENT_ERROR:
        err = result.error or "Client error"
        lower = err.lower()
        if "robots.txt" in lower or "circuit breaker" in lower:
            return PermanentError(err, url=result.url)
        return NetworkError(err, url=result.url)
    return TransientError(result.error or result.status.value, url=result.url, status_code=result.status_code)


def fetch_result_from_error(url: str, err: CrawlerError, *, elapsed: float = 0.0) -> FetchResult:
    """Convert a classified error into a FetchResult."""
    if isinstance(err, TransientError) and (
        "timeout" in err.message.lower() or err.status_code is None and "Timeout" in err.message
    ):
        status = FetchStatus.TIMEOUT
    elif err.status_code is not None:
        status = FetchStatus.HTTP_ERROR
    elif isinstance(err, NetworkError):
        status = FetchStatus.CLIENT_ERROR
    elif isinstance(err, PermanentError):
        status = FetchStatus.HTTP_ERROR if err.status_code else FetchStatus.CLIENT_ERROR
    else:
        status = FetchStatus.UNKNOWN_ERROR
    return FetchResult(
        url=url,
        status=status,
        status_code=err.status_code,
        error=err.message,
        elapsed_seconds=elapsed,
    )


class ErrorStats:
    """Aggregate retry / error counters."""

    def __init__(self) -> None:
        self.by_type: dict[str, int] = defaultdict(int)
        self.successful_retries = 0
        self.failed_after_retries = 0
        self.retry_wait_seconds = 0.0
        self.retry_waits = 0
        self.permanent_urls: dict[str, str] = {}
        self.attempts_logged = 0

    def record_error(self, err: CrawlerError) -> None:
        self.by_type[type(err).__name__] += 1
        if isinstance(err, PermanentError) and err.url:
            self.permanent_urls[err.url] = err.message

    def record_retry_wait(self, seconds: float) -> None:
        self.retry_waits += 1
        self.retry_wait_seconds += seconds

    def record_success_after_retry(self) -> None:
        self.successful_retries += 1

    def record_final_failure(self) -> None:
        self.failed_after_retries += 1

    def get_stats(self) -> dict:
        avg = self.retry_wait_seconds / self.retry_waits if self.retry_waits else 0.0
        return {
            "by_type": dict(self.by_type),
            "successful_retries": self.successful_retries,
            "failed_after_retries": self.failed_after_retries,
            "avg_retry_wait_seconds": round(avg, 4),
            "permanent_urls": dict(self.permanent_urls),
            "attempts_logged": self.attempts_logged,
        }


class CircuitBreaker:
    """
    Simple per-domain circuit breaker.

    Opens after ``failure_threshold`` consecutive failures; stays open for
    ``recovery_timeout`` seconds, then allows a trial request.
    """

    def __init__(self, failure_threshold: int = 5, recovery_timeout: float = 30.0) -> None:
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self._failures: dict[str, int] = defaultdict(int)
        self._opened_at: dict[str, float] = {}

    def allow(self, domain: str) -> bool:
        opened = self._opened_at.get(domain)
        if opened is None:
            return True
        if time.monotonic() - opened >= self.recovery_timeout:
            # Half-open: allow one attempt
            return True
        return False

    def record_success(self, domain: str) -> None:
        self._failures[domain] = 0
        self._opened_at.pop(domain, None)

    def record_failure(self, domain: str) -> None:
        self._failures[domain] += 1
        if self._failures[domain] >= self.failure_threshold:
            if domain not in self._opened_at:
                logger.warning(
                    "🚫 circuit OPEN for %s after %d failures",
                    domain,
                    self._failures[domain],
                )
            self._opened_at[domain] = time.monotonic()

    def get_stats(self) -> dict:
        now = time.monotonic()
        open_domains = {
            d: round(self.recovery_timeout - (now - t), 2)
            for d, t in self._opened_at.items()
            if now - t < self.recovery_timeout
        }
        return {
            "failures": dict(self._failures),
            "open_domains": open_domains,
            "failure_threshold": self.failure_threshold,
            "recovery_timeout": self.recovery_timeout,
        }


class RetryStrategy:
    """Execute async callables with exponential backoff for retryable errors."""

    def __init__(
        self,
        max_retries: int = 3,
        backoff_factor: float = 2.0,
        *,
        base_delay: float = 0.5,
        max_delay: float = 30.0,
        retry_on: Optional[Sequence[Type[CrawlerError]]] = None,
        timeout_growth: float = 1.5,
    ) -> None:
        self.max_retries = max(0, max_retries)
        self.backoff_factor = backoff_factor
        self.base_delay = base_delay
        self.max_delay = max_delay
        self.retry_on = tuple(retry_on) if retry_on is not None else DEFAULT_RETRY_ON
        self.timeout_growth = timeout_growth
        self.stats = ErrorStats()

    def should_retry(self, err: CrawlerError) -> bool:
        return isinstance(err, self.retry_on) and err.retryable

    def delay_for(self, attempt: int, err: Optional[CrawlerError] = None) -> float:
        """Compute sleep before the next attempt (attempt is 0-based failure index)."""
        delay = self.base_delay * (self.backoff_factor ** attempt)
        if isinstance(err, TransientError) and err.status_code == 429:
            delay *= 2.0
        return min(self.max_delay, delay)

    def timeout_scale(self, attempt: int) -> float:
        return self.timeout_growth ** attempt

    async def execute_with_retry(
        self,
        coro: Callable[..., Awaitable[T]],
        *args: Any,
        **kwargs: Any,
    ) -> T:
        """
        Call ``coro(*args, **kwargs)`` with retries.

        Supports:
        - raising ``CrawlerError`` subclasses
        - returning ``FetchResult`` (retries when not ok and classified as retryable)

        Injects ``attempt`` into kwargs when the callable accepts it.
        """
        accepts_attempt = "attempt" in inspect.signature(coro).parameters
        last_error: Optional[CrawlerError] = None
        url_hint = ""
        if args:
            url_hint = str(args[0])
        elif "url" in kwargs:
            url_hint = str(kwargs["url"])

        for attempt in range(self.max_retries + 1):
            self.stats.attempts_logged += 1
            call_kwargs = dict(kwargs)
            if accepts_attempt:
                call_kwargs["attempt"] = attempt

            try:
                result = await coro(*args, **call_kwargs)
            except Exception as exc:  # noqa: BLE001
                err = classify_exception(exc, url=url_hint)
                self.stats.record_error(err)
                last_error = err
                if not self.should_retry(err) or attempt >= self.max_retries:
                    logger.warning(
                        "🏷️  %s | %s | attempt %d/%d | final failure",
                        type(err).__name__,
                        err.url or url_hint,
                        attempt + 1,
                        self.max_retries + 1,
                    )
                    self.stats.record_final_failure()
                    raise err from exc
                wait = self.delay_for(attempt, err)
                self.stats.record_retry_wait(wait)
                logger.warning(
                    "🏷️  %s | %s | attempt %d/%d | retry in %.2fs",
                    type(err).__name__,
                    err.url or url_hint,
                    attempt + 1,
                    self.max_retries + 1,
                    wait,
                )
                await asyncio.sleep(wait)
                continue

            if isinstance(result, FetchResult) and not result.ok:
                err = classify_fetch_result(result)
                assert err is not None
                self.stats.record_error(err)
                last_error = err
                if not self.should_retry(err) or attempt >= self.max_retries:
                    logger.warning(
                        "🏷️  %s | %s | attempt %d/%d | giving up → %s",
                        type(err).__name__,
                        result.url,
                        attempt + 1,
                        self.max_retries + 1,
                        err.message,
                    )
                    if attempt > 0:
                        self.stats.record_final_failure()
                    return result
                wait = self.delay_for(attempt, err)
                self.stats.record_retry_wait(wait)
                logger.warning(
                    "🏷️  %s | %s | attempt %d/%d | retry in %.2fs",
                    type(err).__name__,
                    result.url,
                    attempt + 1,
                    self.max_retries + 1,
                    wait,
                )
                await asyncio.sleep(wait)
                continue

            if attempt > 0:
                self.stats.record_success_after_retry()
                logger.info(
                    "✅ retry succeeded | %s | attempt %d",
                    url_hint or getattr(result, "url", ""),
                    attempt + 1,
                )
            return result

        # Unreachable, but keeps type-checkers happy
        if last_error:
            raise last_error
        raise RuntimeError("execute_with_retry exhausted without result")


# --- parser ---
import logging
from typing import Any, Optional
from urllib.parse import urljoin

from bs4 import BeautifulSoup, Tag





class HTMLParser:
    """Parse HTML into structured fields: title, text, links, metadata, etc."""

    def __init__(self, *, same_domain_only: bool = False) -> None:
        """
        Args:
            same_domain_only: if True, keep only links on the same host as base_url.
        """
        self.same_domain_only = same_domain_only

    async def parse_html(self, html: str, url: str) -> dict[str, Any]:
        """
        Parse HTML and return a structured dict.

        Never raises for malformed markup — returns partial results and logs warnings.
        """
        warnings: list[str] = []
        try:
            soup = BeautifulSoup(html or "", "lxml")
        except Exception as exc:  # noqa: BLE001 — lxml can fail on extreme input
            logger.warning("⚠️  parser fallback to html.parser for %s: %s", url, exc)
            warnings.append(f"lxml failed: {exc}")
            try:
                soup = BeautifulSoup(html or "", "html.parser")
            except Exception as exc2:  # noqa: BLE001
                logger.warning("⚠️  parse failed for %s: %s", url, exc2)
                return ParsedPage(
                    url=url,
                    title="",
                    text="",
                    links=[],
                    metadata={},
                    images=[],
                    headings=[],
                    tables=[],
                    lists=[],
                    warnings=[*warnings, f"parse failed: {exc2}"],
                ).to_dict()

        try:
            metadata = self.extract_metadata(soup)
            title = metadata.get("title") or ""
            text = self.extract_text(soup)
            links = self.extract_links(soup, url)
            images = self.extract_images(soup, url)
            headings = self.extract_headings(soup)
            tables = self.extract_tables(soup)
            lists = self.extract_lists(soup)
        except Exception as exc:  # noqa: BLE001 — partial recovery
            logger.warning("⚠️  partial parse for %s: %s", url, exc)
            warnings.append(f"partial parse: {exc}")
            return ParsedPage(
                url=url,
                title="",
                text="",
                links=[],
                metadata={},
                images=[],
                headings=[],
                tables=[],
                lists=[],
                warnings=warnings,
            ).to_dict()

        page = ParsedPage(
            url=url,
            title=title,
            text=text,
            links=links,
            metadata=metadata,
            images=images,
            headings=headings,
            tables=tables,
            lists=lists,
            warnings=warnings,
        )
        logger.info(
            "📄 parsed %s — title=%r links=%d text_len=%d images=%d",
            url,
            title[:80],
            len(links),
            len(text),
            len(images),
        )
        return page.to_dict()

    def extract_links(self, soup: BeautifulSoup, base_url: str) -> list[str]:
        """Extract absolute http(s) links; optionally same-domain only."""
        base_host = urlparse(base_url).netloc.lower()
        found: list[str] = []
        seen: set[str] = set()

        for tag in soup.find_all("a", href=True):
            href = (tag.get("href") or "").strip()
            if not href or href.startswith(("#", "javascript:", "mailto:", "tel:")):
                continue
            absolute = urljoin(base_url, href)
            if not is_valid_http_url(absolute):
                continue
            # Normalize fragment away for dedup / crawling usefulness
            parsed = urlparse(absolute)
            clean = parsed._replace(fragment="").geturl()
            if self.same_domain_only and parsed.netloc.lower() != base_host:
                continue
            if clean not in seen:
                seen.add(clean)
                found.append(clean)
        return found

    def extract_text(self, soup: BeautifulSoup, selector: Optional[str] = None) -> str:
        """Extract visible text; optional CSS selector scopes the extraction."""
        root: BeautifulSoup | Tag = soup
        if selector:
            node = soup.select_one(selector)
            if node is None:
                logger.warning("⚠️  selector %r matched nothing", selector)
                return ""
            root = node

        # Drop non-content elements before getting text
        working = BeautifulSoup(str(root), "lxml")
        for tag in working(["script", "style", "noscript", "template"]):
            tag.decompose()
        text = working.get_text(separator=" ", strip=True)
        return " ".join(text.split())

    def extract_metadata(self, soup: BeautifulSoup) -> dict[str, str]:
        """Extract title, description, keywords and common Open Graph tags."""
        meta: dict[str, str] = {}

        title_tag = soup.find("title")
        if title_tag and title_tag.string:
            meta["title"] = title_tag.get_text(strip=True)
        elif soup.find("h1"):
            meta["title"] = soup.find("h1").get_text(strip=True)

        for name in ("description", "keywords", "author", "robots"):
            tag = soup.find("meta", attrs={"name": name})
            if tag and tag.get("content"):
                meta[name] = tag["content"].strip()

        for prop in ("og:title", "og:description", "og:image", "og:url"):
            tag = soup.find("meta", attrs={"property": prop})
            if tag and tag.get("content"):
                meta[prop] = tag["content"].strip()

        return meta

    def extract_images(self, soup: BeautifulSoup, base_url: str) -> list[dict[str, str]]:
        """Extract images with absolute src and alt text."""
        images: list[dict[str, str]] = []
        for img in soup.find_all("img"):
            src = (img.get("src") or img.get("data-src") or "").strip()
            if not src:
                continue
            absolute = urljoin(base_url, src)
            if not is_valid_http_url(absolute):
                continue
            images.append(
                {
                    "src": absolute,
                    "alt": (img.get("alt") or "").strip(),
                }
            )
        return images

    def extract_headings(self, soup: BeautifulSoup) -> list[dict[str, str]]:
        """Extract h1–h3 headings with level and text."""
        headings: list[dict[str, str]] = []
        for level in ("h1", "h2", "h3"):
            for tag in soup.find_all(level):
                text = tag.get_text(" ", strip=True)
                if text:
                    headings.append({"level": level, "text": text})
        return headings

    def extract_tables(self, soup: BeautifulSoup) -> list[list[list[str]]]:
        """
        Extract tables as list of rows; each row is a list of cell strings.

        Returns a list of tables (each table = list of rows).
        """
        tables: list[list[list[str]]] = []
        for table in soup.find_all("table"):
            rows: list[list[str]] = []
            for tr in table.find_all("tr"):
                cells = [
                    cell.get_text(" ", strip=True)
                    for cell in tr.find_all(["th", "td"])
                ]
                if cells:
                    rows.append(cells)
            if rows:
                tables.append(rows)
        return tables

    def extract_lists(self, soup: BeautifulSoup) -> list[dict[str, Any]]:
        """Extract ul/ol lists with type and item texts."""
        result: list[dict[str, Any]] = []
        for tag in soup.find_all(["ul", "ol"]):
            # Skip nested lists counted via parent — only top-level items of this list
            items = []
            for li in tag.find_all("li", recursive=False):
                text = li.get_text(" ", strip=True)
                if text:
                    items.append(text)
            if items:
                result.append({"type": tag.name, "items": items})
        return result


# --- storage ---
import csv
import io
import json
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional, Sequence

import aiofiles
import aiosqlite





def standardize_record(data: dict[str, Any], *, status_code: Optional[int] = None) -> dict[str, Any]:
    """Normalize a parsed page / crawl result into the storage schema."""
    crawled_at = data.get("crawled_at") or datetime.now(timezone.utc).isoformat()
    links = data.get("links") or []
    metadata = data.get("metadata") or {}
    return {
        "url": data.get("url", ""),
        "title": data.get("title") or "",
        "text": data.get("text") or "",
        "links": links if isinstance(links, list) else list(links),
        "metadata": metadata if isinstance(metadata, dict) else {},
        "crawled_at": crawled_at,
        "status_code": status_code if status_code is not None else data.get("status_code"),
        "content_type": data.get("content_type") or "",
        "error": data.get("error"),
        "text_length": data.get("text_length", len(data.get("text") or "")),
        "links_count": data.get("links_count", len(links) if isinstance(links, list) else 0),
    }


class DataStorage(ABC):
    """Abstract async storage backend."""

    @abstractmethod
    async def save(self, data: dict) -> None:
        """Persist one record."""

    async def save_many(self, items: Sequence[dict]) -> None:
        for item in items:
            await self.save(item)

    async def flush(self) -> None:
        """Flush any buffers (default: no-op)."""

    async def close(self) -> None:
        await self.flush()

    async def count(self) -> int:
        return 0


class JSONStorage(DataStorage):
    """
    Append-only JSON Lines file (one object per line).

    Efficient for large crawls; readable with ``load_all``.
    """

    def __init__(self, path: str | Path, *, indent: Optional[int] = None) -> None:
        self.path = Path(path)
        self.indent = indent
        self._buffer: list[dict] = []
        self._buffer_size = 10
        self._saved = 0
        self._lock = asyncio.Lock()
        self.path.parent.mkdir(parents=True, exist_ok=True)

    async def save(self, data: dict) -> None:
        record = standardize_record(data)
        async with self._lock:
            self._buffer.append(record)
            if len(self._buffer) >= self._buffer_size:
                await self._flush_unlocked()

    async def flush(self) -> None:
        async with self._lock:
            await self._flush_unlocked()

    async def _flush_unlocked(self) -> None:
        """Flush buffer; caller must hold ``self._lock``."""
        if not self._buffer:
            return
        batch = list(self._buffer)
        self._buffer.clear()
        lines = [
            json.dumps(item, ensure_ascii=False, indent=self.indent) + "\n"
            for item in batch
        ]
        try:
            async with aiofiles.open(self.path, "a", encoding="utf-8") as f:
                await f.writelines(lines)
            self._saved += len(batch)
        except Exception as exc:  # noqa: BLE001
            # Put unwritten records back so a later flush can retry.
            self._buffer = batch + self._buffer
            logger.warning("⚠️  JSONStorage write failed: %s", exc)
            raise

    async def close(self) -> None:
        await self.flush()

    async def count(self) -> int:
        return len(await self.load_all())

    async def load_all(self) -> list[dict]:
        """Read back all records; works for both compact JSONL and indented output."""
        await self.flush()
        if not self.path.exists():
            return []
        async with aiofiles.open(self.path, "r", encoding="utf-8") as f:
            content = await f.read()
        decoder = json.JSONDecoder()
        rows: list[dict] = []
        idx = 0
        end = len(content)
        while idx < end:
            while idx < end and content[idx] in " \t\r\n":
                idx += 1
            if idx >= end:
                break
            obj, idx = decoder.raw_decode(content, idx)
            rows.append(obj)
        return rows


class CSVStorage(DataStorage):
    """Async CSV writer with automatic headers."""

    FIELDNAMES = [
        "url",
        "title",
        "text",
        "links",
        "metadata",
        "crawled_at",
        "status_code",
        "content_type",
        "error",
    ]

    def __init__(self, path: str | Path, *, encoding: str = "utf-8") -> None:
        self.path = Path(path)
        self.encoding = encoding
        self._header_written = self.path.exists() and self.path.stat().st_size > 0
        self._buffer: list[dict] = []
        self._buffer_size = 10
        self._saved = 0
        self._lock = asyncio.Lock()
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def _row(self, record: dict) -> dict[str, Any]:
        return {
            "url": record.get("url", ""),
            "title": record.get("title", ""),
            "text": record.get("text", ""),
            "links": json.dumps(record.get("links") or [], ensure_ascii=False),
            "metadata": json.dumps(record.get("metadata") or {}, ensure_ascii=False),
            "crawled_at": record.get("crawled_at", ""),
            "status_code": record.get("status_code") if record.get("status_code") is not None else "",
            "content_type": record.get("content_type", ""),
            "error": record.get("error") or "",
        }

    async def save(self, data: dict) -> None:
        async with self._lock:
            self._buffer.append(standardize_record(data))
            if len(self._buffer) >= self._buffer_size:
                await self._flush_unlocked()

    async def flush(self) -> None:
        async with self._lock:
            await self._flush_unlocked()

    async def _flush_unlocked(self) -> None:
        """Flush buffer; caller must hold ``self._lock``."""
        if not self._buffer:
            return
        batch = list(self._buffer)
        self._buffer.clear()
        buf = io.StringIO()
        writer = csv.DictWriter(
            buf,
            fieldnames=self.FIELDNAMES,
            extrasaction="ignore",
            quoting=csv.QUOTE_MINIMAL,
        )
        if not self._header_written:
            writer.writeheader()
            self._header_written = True
        for item in batch:
            writer.writerow(self._row(item))
        try:
            async with aiofiles.open(self.path, "a", encoding=self.encoding, newline="") as f:
                await f.write(buf.getvalue())
            self._saved += len(batch)
        except Exception as exc:  # noqa: BLE001
            self._buffer = batch + self._buffer
            logger.warning("⚠️  CSVStorage write failed: %s", exc)
            raise

    async def close(self) -> None:
        await self.flush()

    async def count(self) -> int:
        await self.flush()
        if not self.path.exists():
            return 0
        n = 0
        async with aiofiles.open(self.path, "r", encoding=self.encoding) as f:
            idx = 0
            async for _line in f:
                if idx == 0:
                    idx += 1
                    continue
                n += 1
                idx += 1
        return n

    async def load_all(self) -> list[dict]:
        await self.flush()
        if not self.path.exists():
            return []
        async with aiofiles.open(self.path, "r", encoding=self.encoding, newline="") as f:
            content = await f.read()
        reader = csv.DictReader(io.StringIO(content))
        rows: list[dict] = []
        for row in reader:
            rows.append(
                {
                    "url": row.get("url", ""),
                    "title": row.get("title", ""),
                    "text": row.get("text", ""),
                    "links": json.loads(row["links"]) if row.get("links") else [],
                    "metadata": json.loads(row["metadata"]) if row.get("metadata") else {},
                    "crawled_at": row.get("crawled_at", ""),
                    "status_code": int(row["status_code"]) if row.get("status_code") else None,
                    "content_type": row.get("content_type", ""),
                    "error": row.get("error") or None,
                }
            )
        return rows


class SQLiteStorage(DataStorage):
    """Async SQLite storage with batch inserts."""

    def __init__(self, path: str | Path, *, batch_size: int = 20) -> None:
        self.path = Path(path)
        self.batch_size = batch_size
        self._db: Optional[aiosqlite.Connection] = None
        self._buffer: list[dict] = []
        self._saved = 0
        self._lock = asyncio.Lock()
        self.path.parent.mkdir(parents=True, exist_ok=True)

    async def init_db(self) -> None:
        if self._db is None:
            self._db = await aiosqlite.connect(self.path)
            self._db.row_factory = aiosqlite.Row
        await self._db.execute(
            """
            CREATE TABLE IF NOT EXISTS pages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                url TEXT NOT NULL UNIQUE,
                title TEXT,
                text TEXT,
                links TEXT,
                metadata TEXT,
                crawled_at TEXT,
                status_code INTEGER,
                content_type TEXT,
                error TEXT
            )
            """
        )
        await self._db.execute(
            "CREATE INDEX IF NOT EXISTS idx_pages_crawled_at ON pages(crawled_at)"
        )
        await self._db.execute(
            "CREATE INDEX IF NOT EXISTS idx_pages_title ON pages(title)"
        )
        await self._db.commit()

    async def _ensure(self) -> aiosqlite.Connection:
        if self._db is None:
            await self.init_db()
        assert self._db is not None
        return self._db

    async def save(self, data: dict) -> None:
        async with self._lock:
            self._buffer.append(standardize_record(data))
            if len(self._buffer) >= self.batch_size:
                await self._flush_unlocked()

    async def flush(self) -> None:
        async with self._lock:
            await self._flush_unlocked()

    async def _flush_unlocked(self) -> None:
        """Flush buffer; caller must hold ``self._lock``."""
        if not self._buffer:
            return
        batch = list(self._buffer)
        self._buffer.clear()
        db = await self._ensure()
        rows = [
            (
                r["url"],
                r.get("title"),
                r.get("text"),
                json.dumps(r.get("links") or [], ensure_ascii=False),
                json.dumps(r.get("metadata") or {}, ensure_ascii=False),
                r.get("crawled_at"),
                r.get("status_code"),
                r.get("content_type"),
                r.get("error"),
            )
            for r in batch
        ]
        try:
            await db.executemany(
                """
                INSERT INTO pages (url, title, text, links, metadata, crawled_at, status_code, content_type, error)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(url) DO UPDATE SET
                    title=excluded.title,
                    text=excluded.text,
                    links=excluded.links,
                    metadata=excluded.metadata,
                    crawled_at=excluded.crawled_at,
                    status_code=excluded.status_code,
                    content_type=excluded.content_type,
                    error=excluded.error
                """,
                rows,
            )
            await db.commit()
            self._saved += len(batch)
        except Exception as exc:  # noqa: BLE001
            self._buffer = batch + self._buffer
            logger.warning("⚠️  SQLiteStorage write failed: %s", exc)
            raise

    async def close(self) -> None:
        await self.flush()
        if self._db is not None:
            await self._db.close()
            self._db = None

    async def count(self) -> int:
        await self.flush()
        db = await self._ensure()
        async with db.execute("SELECT COUNT(*) FROM pages") as cur:
            row = await cur.fetchone()
        return int(row[0]) if row else 0

    async def load_all(self) -> list[dict]:
        await self.flush()
        db = await self._ensure()
        rows: list[dict] = []
        async with db.execute(
            "SELECT url, title, text, links, metadata, crawled_at, status_code, content_type, error FROM pages"
        ) as cur:
            async for row in cur:
                rows.append(
                    {
                        "url": row["url"],
                        "title": row["title"],
                        "text": row["text"],
                        "links": json.loads(row["links"] or "[]"),
                        "metadata": json.loads(row["metadata"] or "{}"),
                        "crawled_at": row["crawled_at"],
                        "status_code": row["status_code"],
                        "content_type": row["content_type"],
                        "error": row["error"],
                    }
                )
        return rows


class MultiStorage(DataStorage):
    """Fan-out writer: save to several backends; isolate per-backend errors."""

    def __init__(self, storages: Sequence[DataStorage]) -> None:
        self.storages = list(storages)
        self.save_errors = 0

    async def save(self, data: dict) -> None:
        for storage in self.storages:
            try:
                await storage.save(data)
            except Exception as exc:  # noqa: BLE001
                self.save_errors += 1
                logger.warning(
                    "⚠️  storage %s failed: %s",
                    type(storage).__name__,
                    exc,
                )

    async def flush(self) -> None:
        for storage in self.storages:
            try:
                await storage.flush()
            except Exception as exc:  # noqa: BLE001
                self.save_errors += 1
                logger.warning("⚠️  storage flush %s failed: %s", type(storage).__name__, exc)

    async def close(self) -> None:
        for storage in self.storages:
            try:
                await storage.close()
            except Exception as exc:  # noqa: BLE001
                self.save_errors += 1
                logger.warning("⚠️  storage close %s failed: %s", type(storage).__name__, exc)


# --- sitemap ---
import xml.etree.ElementTree as ET
from urllib.parse import urlparse





def _local(tag: str) -> str:
    if "}" in tag:
        return tag.rsplit("}", 1)[-1]
    return tag


class SitemapParser:
    """Fetch and parse sitemap / sitemap-index documents into URL lists."""

    def __init__(self, *, max_sitemaps: int = 50, max_urls: int = 50_000) -> None:
        self.max_sitemaps = max_sitemaps
        self.max_urls = max_urls
        self._visited_sitemaps: set[str] = set()

    async def fetch_sitemap(self, sitemap_url: str, session=None, *, fetcher=None) -> list[str]:
        """
        Download ``sitemap_url`` and return all page URLs.

        ``session`` is optional — if omitted, a temporary ClientSession is created.
        ``fetcher`` is an optional async callable ``url -> text | None``; when
        given, every download goes through it (e.g. the crawler's polite fetch
        pipeline with rate limiting, robots.txt, and retries) and ``session``
        is ignored. Recursively follows sitemap indexes up to ``max_sitemaps``.
        """
        self._visited_sitemaps.clear()
        if fetcher is not None:
            return await self._fetch_recursive(sitemap_url, None, fetcher)
        own_session = session is None
        if own_session:
            session = aiohttp.ClientSession()
        try:
            return await self._fetch_recursive(sitemap_url, session)
        finally:
            if own_session and session is not None:
                await session.close()

    async def _fetch_recursive(self, sitemap_url: str, session, fetcher=None) -> list[str]:
        if sitemap_url in self._visited_sitemaps:
            return []
        if len(self._visited_sitemaps) >= self.max_sitemaps:
            logger.warning("⚠️  sitemap limit reached (%d)", self.max_sitemaps)
            return []

        self._visited_sitemaps.add(sitemap_url)
        logger.info("🗺️  fetch sitemap: %s", sitemap_url)

        try:
            if fetcher is not None:
                text = await fetcher(sitemap_url)
                if text is None:
                    return []
            else:
                async with session.get(sitemap_url) as resp:
                    if resp.status >= 400:
                        logger.warning("⚠️  sitemap HTTP %s for %s", resp.status, sitemap_url)
                        return []
                    text = await resp.text()
        except Exception as exc:  # noqa: BLE001
            logger.warning("⚠️  sitemap fetch failed %s: %s", sitemap_url, exc)
            return []

        page_urls, nested = self.parse_xml_offline(text)
        collected = list(page_urls)

        for child in nested:
            if len(collected) >= self.max_urls:
                break
            if len(self._visited_sitemaps) >= self.max_sitemaps:
                break
            child_urls = await self._fetch_recursive(child, session, fetcher)
            collected.extend(child_urls)

        seen: set[str] = set()
        unique: list[str] = []
        for u in collected:
            if u not in seen:
                seen.add(u)
                unique.append(u)
            if len(unique) >= self.max_urls:
                break
        return unique

    def parse_xml_offline(self, xml_text: str) -> tuple[list[str], list[str]]:
        """Return ``(page_urls, nested_sitemap_urls)`` without network I/O."""
        try:
            root = ET.fromstring(xml_text)
        except ET.ParseError as exc:
            logger.warning("⚠️  invalid sitemap XML: %s", exc)
            return [], []

        kind = _local(root.tag).lower()
        pages: list[str] = []
        nested: list[str] = []

        if kind == "sitemapindex":
            for el in root.iter():
                if _local(el.tag).lower() == "loc" and el.text:
                    nested.append(el.text.strip())
        elif kind == "urlset":
            for el in root.iter():
                if _local(el.tag).lower() == "loc" and el.text:
                    pages.append(el.text.strip())
        else:
            for el in root.iter():
                if _local(el.tag).lower() != "loc" or not el.text:
                    continue
                loc = el.text.strip()
                path = urlparse(loc).path.lower()
                if path.endswith(".xml") or "sitemap" in path:
                    nested.append(loc)
                else:
                    pages.append(loc)
        return pages, nested


# --- stats ---
import json
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlparse

import aiofiles





class CrawlerStats:
    """Aggregate crawl metrics with JSON / HTML export."""

    def __init__(self) -> None:
        self.total_pages = 0
        self.successful = 0
        self.failed = 0
        self.status_codes: Counter[int] = Counter()
        self.domains: Counter[str] = Counter()
        self.failed_urls: dict[str, str] = {}
        self.started_at: Optional[float] = None
        self.finished_at: Optional[float] = None
        self._extra: dict[str, Any] = {}

    def start(self) -> None:
        self.started_at = time.monotonic()
        self.finished_at = None

    def finish(self) -> None:
        self.finished_at = time.monotonic()

    @property
    def elapsed_seconds(self) -> float:
        if self.started_at is None:
            return 0.0
        end = self.finished_at if self.finished_at is not None else time.monotonic()
        return max(0.0, end - self.started_at)

    @property
    def pages_per_second(self) -> float:
        elapsed = self.elapsed_seconds
        if elapsed <= 0:
            return 0.0
        return self.total_pages / elapsed

    def record_success(self, url: str, status_code: Optional[int] = 200) -> None:
        self.total_pages += 1
        self.successful += 1
        if status_code is not None:
            self.status_codes[int(status_code)] += 1
        self.domains[urlparse(url).netloc.lower() or "unknown"] += 1

    def record_failure(self, url: str, error: str, status_code: Optional[int] = None) -> None:
        self.total_pages += 1
        self.failed += 1
        self.failed_urls[url] = error
        if status_code is not None:
            self.status_codes[int(status_code)] += 1
        self.domains[urlparse(url).netloc.lower() or "unknown"] += 1

    def merge_from_crawler(self, crawler) -> None:
        """Rebuild stats from an AsyncCrawler instance after crawl."""
        self.successful = len(crawler.processed_urls)
        self.failed = len(crawler.failed_urls)
        self.total_pages = self.successful + self.failed
        self.failed_urls = dict(crawler.failed_urls)
        self.status_codes = Counter()
        self.domains = Counter()
        for url, page in crawler.processed_urls.items():
            code = page.get("status_code") or 200
            self.status_codes[int(code)] += 1
            self.domains[urlparse(url).netloc.lower() or "unknown"] += 1
        failed_codes = getattr(crawler, "failed_status_codes", {})
        for url in crawler.failed_urls:
            code = failed_codes.get(url)
            if code is not None:
                self.status_codes[int(code)] += 1
            self.domains[urlparse(url).netloc.lower() or "unknown"] += 1
        if crawler._crawl_start:
            self.started_at = crawler._crawl_start
            self.finished_at = time.monotonic()
        self._extra = {
            "rate": crawler.rate_limiter.get_stats(),
            "robots": crawler.robots.get_stats(),
            "errors": crawler.retry_strategy.stats.get_stats(),
            "circuit": crawler.circuit_breaker.get_stats(),
            "storage_errors": getattr(crawler, "_storage_errors", 0),
        }

    def to_dict(self) -> dict[str, Any]:
        top_domains = [
            {"domain": d, "pages": n}
            for d, n in self.domains.most_common(20)
        ]
        return {
            "total_pages": self.total_pages,
            "successful": self.successful,
            "failed": self.failed,
            "pages_per_second": round(self.pages_per_second, 4),
            "elapsed_seconds": round(self.elapsed_seconds, 4),
            "status_codes": {str(k): v for k, v in sorted(self.status_codes.items())},
            "top_domains": top_domains,
            "failed_urls": dict(self.failed_urls),
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "extra": self._extra,
        }

    def get_stats(self) -> dict[str, Any]:
        return self.to_dict()

    async def export_to_json(self, filename: str | Path) -> Path:
        path = Path(filename)
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(self.to_dict(), ensure_ascii=False, indent=2)
        async with aiofiles.open(path, "w", encoding="utf-8") as f:
            await f.write(payload)
        logger.info("📊 stats JSON → %s", path)
        return path

    async def export_to_html_report(self, filename: str | Path) -> Path:
        path = Path(filename)
        path.parent.mkdir(parents=True, exist_ok=True)
        data = self.to_dict()
        max_domain = max((d["pages"] for d in data["top_domains"]), default=1)
        domain_rows = ""
        for item in data["top_domains"]:
            width = int(100 * item["pages"] / max_domain) if max_domain else 0
            domain_rows += (
                f"<tr><td>{_esc(item['domain'])}</td>"
                f"<td>{item['pages']}</td>"
                f"<td><div class='bar' style='width:{width}%'></div></td></tr>\n"
            )
        status_rows = "".join(
            f"<tr><td>{code}</td><td>{count}</td></tr>\n"
            for code, count in data["status_codes"].items()
        )
        failed_rows = "".join(
            f"<tr><td>{_esc(u)}</td><td>{_esc(e)}</td></tr>\n"
            for u, e in list(data["failed_urls"].items())[:50]
        )
        html = f"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8"/>
<title>Crawler Report</title>
<style>
  body {{ font-family: Georgia, serif; margin: 2rem; background: #f7f4ef; color: #1c1917; }}
  h1 {{ font-size: 1.8rem; }}
  .cards {{ display: flex; flex-wrap: wrap; gap: 1rem; margin: 1.5rem 0; }}
  .card {{ background: #fff; border: 1px solid #e7e5e4; padding: 1rem 1.25rem; min-width: 140px; }}
  .card b {{ display: block; font-size: 1.4rem; }}
  table {{ border-collapse: collapse; width: 100%; margin: 1rem 0; background: #fff; }}
  th, td {{ border: 1px solid #e7e5e4; padding: 0.45rem 0.6rem; text-align: left; }}
  th {{ background: #fafaf9; }}
  .bar {{ height: 10px; background: #0f766e; border-radius: 2px; }}
  .meta {{ color: #78716c; font-size: 0.9rem; }}
</style>
</head>
<body>
  <h1>Crawler Report</h1>
  <p class="meta">Generated { _esc(data['generated_at']) }</p>
  <div class="cards">
    <div class="card"><span>Total</span><b>{data['total_pages']}</b></div>
    <div class="card"><span>Successful</span><b>{data['successful']}</b></div>
    <div class="card"><span>Failed</span><b>{data['failed']}</b></div>
    <div class="card"><span>Speed</span><b>{data['pages_per_second']:.2f}/s</b></div>
    <div class="card"><span>Elapsed</span><b>{data['elapsed_seconds']:.1f}s</b></div>
  </div>

  <h2>Status codes</h2>
  <table><tr><th>Code</th><th>Count</th></tr>{status_rows or "<tr><td colspan=2>—</td></tr>"}</table>

  <h2>Top domains</h2>
  <table><tr><th>Domain</th><th>Pages</th><th></th></tr>{domain_rows or "<tr><td colspan=3>—</td></tr>"}</table>

  <h2>Failed URLs (up to 50)</h2>
  <table><tr><th>URL</th><th>Error</th></tr>{failed_rows or "<tr><td colspan=2>—</td></tr>"}</table>
</body>
</html>
"""
        async with aiofiles.open(path, "w", encoding="utf-8") as f:
            await f.write(html)
        logger.info("📊 HTML report → %s", path)
        return path


def _esc(value: Any) -> str:
    text = str(value)
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


class AsyncCrawler:
    """Full-featured async crawler with pooling, parsing, queues, politeness, retries, storage."""

    def __init__(
        self,
        max_concurrent: int = 10,
        *,
        max_per_domain: int = 2,
        max_depth: int = 2,
        connect_timeout: float = 5.0,
        read_timeout: float = 15.0,
        total_timeout: float = 30.0,
        same_domain_only: bool = False,
        include_patterns: Optional[Sequence[str]] = None,
        exclude_patterns: Optional[Sequence[str]] = None,
        requests_per_second: float = 2.0,
        per_domain_rate_limit: bool = True,
        min_delay: float = 0.0,
        jitter: float = 0.0,
        respect_robots: bool = True,
        user_agent: str = "AsyncCrawlerBot/1.0",
        rotate_user_agent: bool = False,
        user_agents: Optional[Sequence[str]] = None,
        parser: Optional[HTMLParser] = None,
        max_retries: int = 3,
        backoff_factor: float = 2.0,
        retry_strategy: Optional[RetryStrategy] = None,
        circuit_breaker: Optional[CircuitBreaker] = None,
        storage: Optional[DataStorage] = None,
    ) -> None:
        self.max_concurrent = max_concurrent
        self.max_depth = max_depth
        self.same_domain_only = same_domain_only
        self.respect_robots = respect_robots
        self.user_agent = user_agent
        self.rotate_user_agent = rotate_user_agent
        self.user_agents = list(user_agents or DEFAULT_USER_AGENTS)
        if user_agent not in self.user_agents:
            self.user_agents.insert(0, user_agent)

        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.total_timeout = total_timeout

        self.semaphores = SemaphoreManager(max_concurrent, max_per_domain)
        self.rate_limiter = RateLimiter(
            requests_per_second,
            per_domain=per_domain_rate_limit,
            min_delay=min_delay,
            jitter=jitter,
        )
        self.robots = RobotsParser(user_agent=_robots_agent_name(user_agent))
        self.url_filter = URLFilter(
            same_domain_only=same_domain_only,
            include_patterns=include_patterns,
            exclude_patterns=exclude_patterns,
        )
        self.parser = parser or HTMLParser(same_domain_only=same_domain_only)
        self.retry_strategy = retry_strategy or RetryStrategy(
            max_retries=max_retries,
            backoff_factor=backoff_factor,
            retry_on=[TransientError, NetworkError],
        )
        self.circuit_breaker = circuit_breaker or CircuitBreaker()
        self.storage = storage

        self._base_timeout = aiohttp.ClientTimeout(
            total=total_timeout,
            connect=connect_timeout,
            sock_read=read_timeout,
        )
        self._max_per_domain = max_per_domain
        # The ClientSession is created lazily on first use so AsyncCrawler can
        # be constructed outside a running event loop (plain sync code).
        self._session: Optional[aiohttp.ClientSession] = None
        self._closed = False

        self.visited_urls: set[str] = set()
        self.failed_urls: dict[str, str] = {}
        self.processed_urls: dict[str, dict] = {}
        self.queue = CrawlerQueue()
        self._domain_errors: dict[str, int] = {}
        self._robots_locks: dict[str, asyncio.Lock] = {}
        self._crawl_start: float = 0.0
        self._pages_done: int = 0
        self._pages_reserved: int = 0
        self._pages_lock = asyncio.Lock()
        # Pages currently being processed end-to-end (fetch + parse + persist +
        # enqueue), unlike semaphores.active_tasks which only covers the HTTP part.
        self._in_flight: int = 0
        self.failed_status_codes: dict[str, int] = {}
        self._storage_errors = 0

    def _timeout_for_attempt(self, attempt: int) -> aiohttp.ClientTimeout:
        scale = self.retry_strategy.timeout_scale(attempt)
        return aiohttp.ClientTimeout(
            total=self.total_timeout * scale,
            connect=self.connect_timeout * scale,
            sock_read=self.read_timeout * scale,
        )

    def _pick_user_agent(self) -> str:
        if self.rotate_user_agent and self.user_agents:
            return random.choice(self.user_agents)
        return self.user_agent

    def _make_session(self) -> aiohttp.ClientSession:
        connector = aiohttp.TCPConnector(
            limit=self.max_concurrent,
            limit_per_host=self._max_per_domain,
            ttl_dns_cache=300,
        )
        return aiohttp.ClientSession(
            timeout=self._base_timeout,
            connector=connector,
            raise_for_status=False,
            headers={"User-Agent": self.user_agent},
        )

    async def _ensure_session(self) -> aiohttp.ClientSession:
        """Create the shared ClientSession on first use (requires a running loop)."""
        if self._closed:
            raise RuntimeError("Crawler session is closed. Create a new AsyncCrawler.")
        if self._session is None or self._session.closed:
            self._session = self._make_session()
        return self._session

    async def _ensure_robots(self, url: str, user_agent: Optional[str] = None) -> None:
        if not self.respect_robots:
            return
        domain = domain_of(url)
        if domain in self.robots._parsers:
            return
        # Per-domain lock: concurrent workers must not download the same
        # robots.txt several times while the cache is still empty.
        lock = self._robots_locks.setdefault(domain, asyncio.Lock())
        async with lock:
            if domain in self.robots._parsers:  # filled while we waited
                return
            session = await self._ensure_session()
            # robots.txt is an ordinary request to the domain, so it must obey
            # the same rate limit and concurrency caps as page fetches.
            await self.rate_limiter.acquire(domain)
            async with self.semaphores.acquire(url):
                await self.robots.fetch_robots(url, session)
            agent = _robots_agent_name(user_agent or self.user_agent)
            delay = self.robots.get_crawl_delay(url, agent)
            if delay > 0:
                self.rate_limiter.set_domain_min_delay(domain, delay)
                logger.info("⏱️  robots Crawl-delay=%.2fs for %s", delay, domain)

    def _progress_line(self) -> str:
        elapsed = max(time.monotonic() - self._crawl_start, 1e-9)
        speed = self._pages_done / elapsed
        q = self.queue.get_stats()
        return (
            f"📄 done={self._pages_done} | ⏳ queue={q['pending']} | "
            f"❌ fail={len(self.failed_urls)} | ⚡️ {speed:.2f} pages/s | "
            f"active={self.semaphores.active_tasks}"
        )

    async def fetch_url(self, url: str) -> str:
        result = await self.fetch_url_detailed(url)
        return result.content or ""

    async def _fetch_once(self, url: str, *, attempt: int = 0) -> FetchResult:
        """Single attempt (no retries). Used by RetryStrategy."""
        session = await self._ensure_session()

        url = normalize_url(url)
        domain = domain_of(url)

        if not self.circuit_breaker.allow(domain):
            return FetchResult(
                url=url,
                status=FetchStatus.CLIENT_ERROR,
                error=f"Circuit breaker open for {domain}",
            )

        # Pick the actual request User-Agent first so robots.txt is checked
        # for the same agent the request will be sent with (matters with rotation).
        ua = self._pick_user_agent()

        await self._ensure_robots(url, ua)
        if self.respect_robots and not self.robots.can_fetch(
            url, _robots_agent_name(ua)
        ):
            return FetchResult(
                url=url,
                status=FetchStatus.CLIENT_ERROR,
                error="Blocked by robots.txt",
            )

        await self.rate_limiter.acquire(domain)
        headers = {"User-Agent": ua}
        timeout = self._timeout_for_attempt(attempt)

        async with self.semaphores.acquire(url):
            logger.info("▶️  start fetch: %s (attempt %d)", url, attempt + 1)
            with timer() as t:
                try:
                    async with session.get(
                        url, headers=headers, timeout=timeout
                    ) as response:
                        text = await response.text()
                        if response.status >= 400:
                            err = classify_http_status(
                                response.status,
                                response.reason or "",
                                url=url,
                            )
                            elapsed = t["elapsed"]
                            self._on_domain_error(domain)
                            self.circuit_breaker.record_failure(domain)
                            logger.warning(
                                "🚫 HTTP error: %s (status=%s, %.2fs)",
                                url,
                                response.status,
                                elapsed,
                            )
                            return fetch_result_from_error(url, err, elapsed=elapsed)

                        elapsed = t["elapsed"]
                        self._domain_errors[domain] = 0
                        self.circuit_breaker.record_success(domain)
                        content_type = (
                            (response.headers.get("Content-Type") or "")
                            .split(";")[0]
                            .strip()
                            .lower()
                        )
                        logger.info(
                            "✅ success: %s (HTTP %s, %.2fs, %d bytes)",
                            url,
                            response.status,
                            elapsed,
                            len(text),
                        )
                        return FetchResult(
                            url=url,
                            status=FetchStatus.SUCCESS,
                            content=text,
                            status_code=response.status,
                            elapsed_seconds=elapsed,
                            content_type=content_type or None,
                        )
                except asyncio.TimeoutError:
                    elapsed = t["elapsed"]
                    self._on_domain_error(domain)
                    self.circuit_breaker.record_failure(domain)
                    err = TransientError("TimeoutError", url=url)
                    logger.warning("⏰ timeout: %s (%.2fs)", url, elapsed)
                    return fetch_result_from_error(url, err, elapsed=elapsed)
                except aiohttp.ServerTimeoutError as exc:
                    elapsed = t["elapsed"]
                    self._on_domain_error(domain)
                    self.circuit_breaker.record_failure(domain)
                    err = classify_exception(exc, url=url)
                    logger.warning("⏰ timeout: %s (%s, %.2fs)", url, exc, elapsed)
                    return fetch_result_from_error(url, err, elapsed=elapsed)
                except aiohttp.ClientError as exc:
                    elapsed = t["elapsed"]
                    self._on_domain_error(domain)
                    self.circuit_breaker.record_failure(domain)
                    err = classify_exception(exc, url=url)
                    logger.warning(
                        "⚠️  client error: %s (%s: %s)",
                        url,
                        type(exc).__name__,
                        exc,
                    )
                    return fetch_result_from_error(url, err, elapsed=elapsed)
                except Exception as exc:  # noqa: BLE001
                    elapsed = t["elapsed"]
                    self._on_domain_error(domain)
                    self.circuit_breaker.record_failure(domain)
                    err = classify_exception(exc, url=url)
                    logger.warning(
                        "⚠️  unexpected error: %s (%s: %s)",
                        url,
                        type(exc).__name__,
                        exc,
                    )
                    return FetchResult(
                        url=url,
                        status=FetchStatus.UNKNOWN_ERROR,
                        error=f"{type(exc).__name__}: {exc}",
                        elapsed_seconds=elapsed,
                    )

    async def fetch_url_detailed(self, url: str) -> FetchResult:
        """Download a page with politeness, concurrency, and automatic retries."""
        return await self.retry_strategy.execute_with_retry(self._fetch_once, url)

    def _on_domain_error(self, domain: str) -> None:
        n = self._domain_errors.get(domain, 0) + 1
        self._domain_errors[domain] = n
        backoff = min(30.0, (2 ** min(n, 5)) * 0.25)
        self.rate_limiter.record_backoff(domain, backoff)
        logger.info("📈 backoff %.2fs for domain %s (errors=%d)", backoff, domain, n)

    async def fetch_and_parse(self, url: str) -> dict[str, Any]:
        result = await self.fetch_url_detailed(url)
        if not result.ok or result.content is None:
            page = ParsedPage(
                url=url,
                error=result.error or result.status.value,
            )
            data = page.to_dict()
            data["status_code"] = result.status_code
            data["content_type"] = result.content_type
            return data

        content_type = result.content_type or "text/html"
        # Only run the HTML parser on HTML-like responses; keep raw text otherwise
        # (JSON, plain text, etc. must not be force-parsed as HTML).
        if "html" not in content_type:
            page = ParsedPage(url=url, text=result.content)
            data = page.to_dict()
            data["status_code"] = result.status_code
            data["content_type"] = content_type
            return data

        parsed = await self.parser.parse_html(result.content, url)
        parsed["status_code"] = result.status_code
        parsed["content_type"] = content_type
        return parsed

    async def fetch_and_parse_many(self, urls: list[str]) -> list[dict[str, Any]]:
        return list(await asyncio.gather(*[self.fetch_and_parse(url) for url in urls]))

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        bodies = await asyncio.gather(*[self.fetch_url(url) for url in urls])
        return dict(zip(urls, bodies))

    async def fetch_urls_detailed(self, urls: list[str]) -> CrawlStats:
        with timer() as t:
            results = await asyncio.gather(
                *[self.fetch_url_detailed(url) for url in urls]
            )
        stats = CrawlStats(elapsed_seconds=t["elapsed"])
        for result in results:
            stats.add(result)
        return stats

    async def _persist(self, page: dict[str, Any]) -> None:
        if self.storage is None:
            return
        try:
            await self.storage.save(standardize_record(page))
            return
        except Exception as exc:  # noqa: BLE001 — never crash the crawl on I/O
            logger.warning(
                "⚠️  storage save failed for %s: %s — retrying write",
                page.get("url"),
                exc,
            )
        # Backends keep unwritten records in their buffer on write failure,
        # so retrying the flush retries the failed write itself.
        await self._flush_storage_with_retries()

    async def _flush_storage_with_retries(self, retries: int = 3) -> bool:
        """Flush storage with up to ``retries`` attempts and short backoff."""
        for attempt in range(1, retries + 1):
            try:
                await self.storage.flush()
                if attempt > 1:
                    logger.info("💾 storage flush succeeded on attempt %d", attempt)
                return True
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "⚠️  storage flush failed (attempt %d/%d): %s",
                    attempt,
                    retries,
                    exc,
                )
                if attempt < retries:
                    await asyncio.sleep(0.1 * (2 ** (attempt - 1)))
        self._storage_errors += 1
        return False

    async def crawl(
        self,
        start_urls: list[str],
        max_pages: int = 100,
        *,
        same_domain_only: Optional[bool] = None,
        max_depth: Optional[int] = None,
        save_path: Optional[str | Path] = None,
    ) -> list[dict[str, Any]]:
        if same_domain_only is not None:
            self.same_domain_only = same_domain_only
            self.url_filter.same_domain_only = same_domain_only
            self.parser.same_domain_only = same_domain_only
        depth_limit = self.max_depth if max_depth is None else max_depth

        self.visited_urls.clear()
        self.failed_urls.clear()
        self.processed_urls.clear()
        self.failed_status_codes.clear()
        self.queue = CrawlerQueue()
        self._pages_done = 0
        self._pages_reserved = 0
        self._in_flight = 0
        self._storage_errors = 0
        self._crawl_start = time.monotonic()
        self.url_filter.seed_domains(start_urls)

        if isinstance(self.storage, SQLiteStorage):
            await self.storage.init_db()

        for url in start_urls:
            norm = normalize_url(url)
            if self.url_filter.allow(norm):
                self.queue.add_url(norm, priority=10, depth=0)

        workers = [
            asyncio.create_task(self._worker(depth_limit, max_pages))
            for _ in range(self.max_concurrent)
        ]
        await asyncio.gather(*workers)

        if self.storage is not None:
            await self._flush_storage_with_retries()

        results = list(self.processed_urls.values())
        if save_path:
            await self._save_results(save_path, results)

        logger.info("Crawl finished. %s", self._progress_line())
        logger.info("Rate stats: %s", self.rate_limiter.get_stats())
        logger.info("Robots stats: %s", self.robots.get_stats())
        logger.info("Retry/error stats: %s", self.retry_strategy.stats.get_stats())
        logger.info("Circuit breaker: %s", self.circuit_breaker.get_stats())
        return results

    async def _claim_page_slot(self, url: str, max_pages: int) -> bool:
        """
        Atomically mark ``url`` visited and reserve a page slot.

        Returns False if the URL was already visited or ``max_pages`` is reached.
        """
        async with self._pages_lock:
            if url in self.visited_urls:
                return False
            if self._pages_reserved >= max_pages:
                return False
            self.visited_urls.add(url)
            self._pages_reserved += 1
            return True

    async def _worker(self, depth_limit: int, max_pages: int) -> None:
        idle_rounds = 0
        while True:
            async with self._pages_lock:
                if self._pages_reserved >= max_pages:
                    return

            url = await self.queue.get_next(wait=True, timeout=0.3)
            if url is None:
                idle_rounds += 1
                # Only exit when no worker is still processing a page — an active
                # worker may yet enqueue new links (parse/persist take time too).
                if idle_rounds >= 3 and self._in_flight == 0:
                    return
                continue
            idle_rounds = 0

            if not await self._claim_page_slot(url, max_pages):
                async with self._pages_lock:
                    at_limit = self._pages_reserved >= max_pages
                if at_limit:
                    return
                continue

            depth = self.queue.get_depth(url)
            self._in_flight += 1
            try:
                await self._process_page(url, depth, depth_limit)
            finally:
                self._in_flight -= 1
                self._pages_done += 1
                print(self._progress_line(), flush=True)

    async def _process_page(self, url: str, depth: int, depth_limit: int) -> None:
        """Fetch, parse, persist one page and enqueue its links."""
        try:
            page = await self.fetch_and_parse(url)
        except Exception as exc:  # noqa: BLE001
            err = f"{type(exc).__name__}: {exc}"
            self.failed_urls[url] = err
            self.queue.mark_failed(url, err)
            return

        if page.get("error"):
            err = str(page["error"])
            self.failed_urls[url] = err
            code = page.get("status_code")
            if code is not None:
                self.failed_status_codes[url] = int(code)
            self.queue.mark_failed(url, err)
        else:
            self.processed_urls[url] = page
            self.queue.mark_processed(url, page)
            await self._persist(page)
            if depth < depth_limit:
                await self._enqueue_links(
                    page.get("links") or [], depth + 1, from_url=url
                )

    async def _enqueue_links(self, links: list[str], depth: int, *, from_url: str) -> None:
        for link in links:
            norm = normalize_url(link)
            if norm in self.visited_urls:
                continue
            if not self.url_filter.allow(norm, from_url=from_url):
                continue
            self.queue.add_url(norm, priority=0, depth=depth)

    async def _save_results(self, path: str | Path, results: list[dict]) -> None:
        """Persist full standardized crawl pages (+ meta) to JSON."""
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        pages = [standardize_record(p) for p in results]
        payload = {
            "count": len(pages),
            "failed": self.failed_urls,
            "rate": self.rate_limiter.get_stats(),
            "robots": self.robots.get_stats(),
            "errors": self.retry_strategy.stats.get_stats(),
            "circuit": self.circuit_breaker.get_stats(),
            "storage_errors": self._storage_errors,
            "pages": pages,
        }

        async with aiofiles.open(path, "w", encoding="utf-8") as f:
            await f.write(json.dumps(payload, ensure_ascii=False, indent=2))
        logger.info("💾 saved results → %s (%d pages)", path, len(pages))

    async def close(self) -> None:
        if self.storage is not None:
            try:
                await self.storage.close()
            except Exception as exc:  # noqa: BLE001
                logger.warning("⚠️  storage close failed: %s", exc)
        if self._session is not None and not self._session.closed:
            await self._session.close()
            await asyncio.sleep(0.05)
        self._session = None
        self._closed = True
        logger.info("Session closed")

    async def __aenter__(self) -> "AsyncCrawler":
        await self._ensure_session()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()


async def fetch_sequential(crawler: AsyncCrawler, urls: list[str]) -> CrawlStats:
    stats = CrawlStats()
    with timer() as t:
        for url in urls:
            stats.add(await crawler.fetch_url_detailed(url))
    stats.elapsed_seconds = t["elapsed"]
    return stats


# ------------------------------------------------------------------ demos
async def demo_day1() -> None:
    """Day 1 demo: parallel vs sequential loading of several URLs, with timing."""
    print("=" * 60)
    print("Day 1 demo: параллельная загрузка vs последовательная")
    print("=" * 60)
    urls = [
        "https://example.com",
        "https://example.org",
        "https://example.net",
        "https://httpbin.org/delay/1",
        "https://httpbin.org/delay/2",
        "https://httpbin.org/status/404",
        "https://this-domain-does-not-exist.invalid",
    ]

    async with AsyncCrawler(
        max_concurrent=5,
        respect_robots=False,
        requests_per_second=50,
        min_delay=0,
        jitter=0,
        max_retries=0,
    ) as crawler:
        print(f"\nПоследовательная загрузка {len(urls)} URL...")
        with timer() as t_seq:
            for url in urls:
                await crawler.fetch_url_detailed(url)

        print(f"Параллельная загрузка {len(urls)} URL...")
        with timer() as t_par:
            results = await asyncio.gather(
                *[crawler.fetch_url_detailed(url) for url in urls]
            )

    print("\nСтатусы запросов:")
    for r in results:
        mark = "OK " if r.ok else "ERR"
        print(f"  [{mark}] {r.url} → {r.status_code or r.error}")

    ok = sum(1 for r in results if r.ok)
    speedup = t_seq["elapsed"] / max(t_par["elapsed"], 1e-9)
    print(f"\nУспешно: {ok}/{len(urls)}")
    print(f"Последовательно: {t_seq['elapsed']:.2f}s")
    print(f"Параллельно:     {t_par['elapsed']:.2f}s")
    print(f"Ускорение:       x{speedup:.1f}")


async def demo_day2() -> None:
    """Day 2 demo: fetch + parse pages, structured output and stats."""
    print("=" * 60)
    print("Day 2 demo: парсинг HTML и извлечение данных")
    print("=" * 60)
    urls = [
        "https://example.com",
        "https://example.org",
        "https://httpbin.org/html",
    ]

    async with AsyncCrawler(
        max_concurrent=3,
        respect_robots=False,
        requests_per_second=50,
        min_delay=0,
        jitter=0,
        max_retries=1,
    ) as crawler:
        pages = await crawler.fetch_and_parse_many(urls)

    for page in pages:
        summary = {
            "url": page.get("url"),
            "title": page.get("title"),
            "text_length": page.get("text_length"),
            "links_count": page.get("links_count"),
            "links": (page.get("links") or [])[:5],
            "images_count": page.get("images_count"),
            "headings": [h.get("text") for h in (page.get("headings") or [])[:3]],
            "error": page.get("error"),
        }
        print("\n" + json.dumps(summary, ensure_ascii=False, indent=2))

    total_links = sum(p.get("links_count") or 0 for p in pages)
    total_text = sum(p.get("text_length") or 0 for p in pages)
    print(
        f"\nИтого: {len(pages)} страниц, {total_links} ссылок, "
        f"{total_text} символов текста"
    )


async def demo_day5_day6() -> None:
    print("=" * 60)
    print("Day 5–6 demo: retries + multi storage")
    print("=" * 60)

    out_dir = Path(__file__).resolve().parent.parent / "output"
    out_dir.mkdir(parents=True, exist_ok=True)

    json_storage = JSONStorage(out_dir / "pages.jsonl")
    csv_storage = CSVStorage(out_dir / "pages.csv")
    db_storage = SQLiteStorage(out_dir / "crawler.db")
    await db_storage.init_db()
    storage = MultiStorage([json_storage, csv_storage, db_storage])

    retry = RetryStrategy(
        max_retries=3,
        backoff_factor=2.0,
        base_delay=0.3,
        retry_on=[TransientError, NetworkError],
    )

    async with AsyncCrawler(
        max_concurrent=3,
        max_per_domain=1,
        max_depth=0,
        same_domain_only=True,
        requests_per_second=2.0,
        min_delay=0.2,
        respect_robots=False,
        max_retries=3,
        retry_strategy=retry,
        storage=storage,
        user_agent="AsyncCrawlerBot/1.0",
    ) as crawler:
        # Mix of good / permanent / possibly transient endpoints
        urls = [
            "https://example.com",
            "https://httpbin.org/status/404",
            "https://httpbin.org/status/503",
            "https://httpbin.org/delay/1",
        ]
        print("\nFetching sample URLs with retries...")
        for url in urls:
            result = await crawler.fetch_url_detailed(url)
            mark = "OK" if result.ok else "FAIL"
            print(f"  [{mark}] {url} → {result.error or result.status_code}")

        print("\nCrawl + persist example.com ...")
        results = await crawler.crawl(
            start_urls=["https://example.com"],
            max_pages=5,
            same_domain_only=True,
            max_depth=0,
            save_path=out_dir / "crawl_report.json",
        )

        print(f"\nОбработано: {len(results)} страниц")
        print(f"Error stats: {crawler.retry_strategy.stats.get_stats()}")
        print(f"Circuit:     {crawler.circuit_breaker.get_stats()}")
        print(f"JSON lines:  {await json_storage.count()}")
        print(f"CSV rows:    {await csv_storage.count()}")
        print(f"SQLite rows: {await db_storage.count()}")
        print(f"Storage errs:{crawler._storage_errors}")

        sample = await json_storage.load_all()
        if sample:
            print("\nSample JSON record:")
            print(json.dumps({k: sample[0].get(k) for k in ("url", "title", "crawled_at", "links_count")},
                             ensure_ascii=False, indent=2))


async def demo_day3_day4() -> None:
    print("=" * 60)
    print("Day 3–4 demo")
    print("=" * 60)
    out = Path(__file__).resolve().parent.parent / "output" / "crawl_results.json"
    async with AsyncCrawler(
        max_concurrent=3,
        max_per_domain=1,
        max_depth=1,
        same_domain_only=True,
        requests_per_second=1.5,
        min_delay=0.3,
        jitter=0.1,
        respect_robots=True,
        max_retries=2,
        user_agent="AsyncCrawlerBot/1.0",
        exclude_patterns=[r"\.(pdf|zip|jpg|png)(\?|$)", r"/login"],
    ) as crawler:
        results = await crawler.crawl(
            start_urls=["https://example.com"],
            max_pages=15,
            same_domain_only=True,
            save_path=out,
        )
        print(f"\nОбработано: {len(results)} страниц")


async def main() -> None:
    print("=" * 60)
    print("Day 7 demo: AdvancedCrawler")
    print("=" * 60)
    root = Path(__file__).resolve().parent.parent
    cfg_path = root / "config.yaml"
    cfg = load_config(cfg_path if cfg_path.exists() else None)
    cfg["max_pages"] = 5
    cfg["max_depth"] = 0
    cfg["respect_robots"] = False
    cfg["output_dir"] = str(root / "output")
    cfg["logging"] = {"level": "INFO", "file": str(root / "logs" / "crawler.log")}

    async with AdvancedCrawler(config=cfg) as crawler:
        await crawler.crawl()
        stats = crawler.get_stats()
        print(f"Обработано: {stats['total_pages']} страниц")
        print(f"Успешно: {stats['successful']}")
        print(f"Ошибок: {stats['failed']}")
        await crawler.export_to_json(root / "output" / "stats.json")
        await crawler.export_to_html_report(root / "output" / "report.html")
        print("Reports → output/stats.json, output/report.html")




# --- advanced ---
import time
from pathlib import Path
from typing import Any, Optional, Sequence





class AdvancedCrawler:
    """High-level crawler facade used by CLI and demos."""

    def __init__(
        self,
        config: Optional[dict[str, Any]] = None,
        *,
        crawler: Optional[AsyncCrawler] = None,
    ) -> None:
        self.config = config or load_config()
        log_cfg = self.config.get("logging") or {}
        setup_logging(
            log_cfg.get("level", "INFO"),
            log_file=log_cfg.get("file"),
            force=True,
        )

        self.stats = CrawlerStats()
        self.sitemap_parser = SitemapParser()
        self._results: list[dict[str, Any]] = []
        self._max_pages = int(self.config.get("max_pages", 50))

        self.storage = self._build_storage()
        self.crawler = crawler or self._build_crawler()

        # Hook progress printer onto underlying crawler
        self.crawler._progress_line = self._progress_line  # type: ignore[method-assign]

    @classmethod
    def from_config(cls, path: str | Path) -> "AdvancedCrawler":
        return cls(config=load_config(path))

    def _build_storage(self):
        out = Path(self.config.get("output_dir", "output"))
        out.mkdir(parents=True, exist_ok=True)
        flags = self.config.get("storage") or {}
        backends = []
        if flags.get("json", True):
            backends.append(JSONStorage(out / "pages.jsonl"))
        if flags.get("csv", True):
            backends.append(CSVStorage(out / "pages.csv"))
        if flags.get("sqlite", True):
            backends.append(SQLiteStorage(out / "crawler.db"))
        if not backends:
            return None
        if len(backends) == 1:
            return backends[0]
        return MultiStorage(backends)

    def _build_crawler(self) -> AsyncCrawler:
        cfg = self.config
        return AsyncCrawler(
            max_concurrent=int(cfg.get("max_concurrent", 5)),
            max_per_domain=int(cfg.get("max_per_domain", 2)),
            max_depth=int(cfg.get("max_depth", 2)),
            same_domain_only=bool(cfg.get("same_domain_only", True)),
            include_patterns=cfg.get("include_patterns") or None,
            exclude_patterns=cfg.get("exclude_patterns") or None,
            requests_per_second=float(cfg.get("requests_per_second", 2.0)),
            min_delay=float(cfg.get("min_delay", 0.0)),
            jitter=float(cfg.get("jitter", 0.0)),
            respect_robots=bool(cfg.get("respect_robots", True)),
            user_agent=str(cfg.get("user_agent", "AsyncCrawlerBot/1.0")),
            max_retries=int(cfg.get("max_retries", 3)),
            storage=self.storage,
        )

    def _progress_line(self) -> str:
        c = self.crawler
        elapsed = max(time.monotonic() - c._crawl_start, 1e-9) if c._crawl_start else 1e-9
        q = c.queue.get_stats()
        return format_progress(
            done=c._pages_done,
            total=self._max_pages,
            failed=len(c.failed_urls),
            queue=q["pending"],
            active=c.semaphores.active_tasks,
            elapsed=elapsed,
        )

    async def _seed_from_sitemaps(self, sitemap_urls: Sequence[str]) -> list[str]:
        if not sitemap_urls:
            return []

        async def polite_fetch(url: str) -> Optional[str]:
            # Sitemap downloads go through the crawler's full pipeline so they
            # respect rate limits, robots.txt, retries, and concurrency caps.
            result = await self.crawler.fetch_url_detailed(url)
            if not result.ok:
                logger.warning("⚠️  sitemap fetch failed %s: %s", url, result.error)
                return None
            return result.content

        found: list[str] = []
        for sm in sitemap_urls:
            urls = await self.sitemap_parser.fetch_sitemap(sm, fetcher=polite_fetch)
            found.extend(urls)
            logger.info("🗺️  sitemap %s → %d URLs", sm, len(urls))
        seen: set[str] = set()
        unique: list[str] = []
        for u in found:
            if u not in seen:
                seen.add(u)
                unique.append(u)
        return unique

    async def crawl(
        self,
        start_urls: Optional[Sequence[str]] = None,
        *,
        max_pages: Optional[int] = None,
        max_depth: Optional[int] = None,
        sitemaps: Optional[Sequence[str]] = None,
        save_path: Optional[str | Path] = None,
    ) -> list[dict[str, Any]]:
        cfg = self.config
        urls = list(start_urls or cfg.get("start_urls") or [])
        sm_list = list(sitemaps if sitemaps is not None else (cfg.get("sitemaps") or []))
        self._max_pages = int(max_pages if max_pages is not None else cfg.get("max_pages", 50))
        depth = max_depth if max_depth is not None else cfg.get("max_depth")

        if sm_list:
            sm_urls = await self._seed_from_sitemaps(sm_list)
            urls = list(dict.fromkeys([*urls, *sm_urls]))

        if not urls:
            raise ValueError("No start URLs or sitemap URLs provided")

        out_dir = Path(cfg.get("output_dir", "output"))
        out_dir.mkdir(parents=True, exist_ok=True)
        report_path = save_path or (out_dir / "crawl_report.json")

        self.stats.start()
        logger.info(
            "🚀 AdvancedCrawler start: %d seeds, max_pages=%d",
            len(urls),
            self._max_pages,
        )
        self._results = await self.crawler.crawl(
            start_urls=urls,
            max_pages=self._max_pages,
            same_domain_only=cfg.get("same_domain_only"),
            max_depth=depth,
            save_path=report_path,
        )
        self.stats.finish()
        self.stats.merge_from_crawler(self.crawler)
        return self._results

    def get_stats(self) -> dict[str, Any]:
        return self.stats.get_stats()

    async def export_to_json(self, filename: str | Path) -> Path:
        return await self.stats.export_to_json(filename)

    async def export_to_html_report(self, filename: str | Path) -> Path:
        return await self.stats.export_to_html_report(filename)

    async def close(self) -> None:
        await self.crawler.close()

    async def __aenter__(self) -> "AdvancedCrawler":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()


# --- cli ---
import argparse
import asyncio
from pathlib import Path
from typing import Optional, Sequence


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="crawler",
        description="Async web crawler (Days 1–7)",
    )
    p.add_argument("--urls", nargs="+", help="Start URL(s)")
    p.add_argument("--sitemap", nargs="+", dest="sitemaps", help="Sitemap URL(s)")
    p.add_argument("--max-pages", type=int, help="Maximum pages to crawl")
    p.add_argument("--max-depth", type=int, help="Maximum link depth")
    p.add_argument("--output", type=str, help="JSON crawl report path")
    p.add_argument("--html-report", type=str, help="HTML stats report path")
    p.add_argument("--config", type=str, help="YAML/JSON config file")
    p.add_argument(
        "--respect-robots",
        dest="respect_robots",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Respect robots.txt (default: from config / True)",
    )
    p.add_argument(
        "--rate-limit",
        type=float,
        dest="requests_per_second",
        help="Requests per second",
    )
    p.add_argument("--max-concurrent", type=int, help="Global concurrency")
    p.add_argument(
        "--same-domain-only",
        dest="same_domain_only",
        action=argparse.BooleanOptionalAction,
        default=None,
    )
    p.add_argument("--log-file", type=str, help="Log file path")
    p.add_argument("--log-level", type=str, default=None, help="DEBUG/INFO/WARNING/ERROR")
    return p


def resolve_cli_config(args: argparse.Namespace) -> dict[str, Any]:
    """Build the effective config from defaults, config file, and CLI flags."""
    cfg = load_config(args.config)

    if args.urls:
        cfg["start_urls"] = args.urls
    elif args.sitemaps:
        # --sitemap without --urls: never fall back to the default start URL
        # (https://example.com) — crawl only what the user asked for. URLs
        # explicitly listed in the config file are still honoured.
        file_urls = (
            read_config_file(args.config).get("start_urls") if args.config else None
        )
        cfg["start_urls"] = list(file_urls or [])
    if args.sitemaps:
        cfg["sitemaps"] = args.sitemaps
    if args.max_pages is not None:
        cfg["max_pages"] = args.max_pages
    if args.max_depth is not None:
        cfg["max_depth"] = args.max_depth
    if args.respect_robots is not None:
        cfg["respect_robots"] = args.respect_robots
    if args.requests_per_second is not None:
        cfg["requests_per_second"] = args.requests_per_second
    if args.max_concurrent is not None:
        cfg["max_concurrent"] = args.max_concurrent
    if args.same_domain_only is not None:
        cfg["same_domain_only"] = args.same_domain_only
    if args.log_file:
        cfg.setdefault("logging", {})
        cfg["logging"]["file"] = args.log_file
    if args.log_level:
        cfg.setdefault("logging", {})
        cfg["logging"]["level"] = args.log_level
    return cfg


async def async_main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    cfg = resolve_cli_config(args)

    out_dir = Path(cfg.get("output_dir", "output"))
    out_dir.mkdir(parents=True, exist_ok=True)
    report = args.output or str(out_dir / "crawl_report.json")
    html_report = args.html_report or str(out_dir / "report.html")
    stats_json = str(out_dir / "stats.json")

    crawler = AdvancedCrawler(config=cfg)
    try:
        results = await crawler.crawl(save_path=report)
        stats = crawler.get_stats()
        print(f"\nОбработано: {stats['total_pages']} страниц")
        print(f"Успешно:    {stats['successful']}")
        print(f"Ошибок:     {stats['failed']}")
        print(f"Скорость:   {stats['pages_per_second']:.2f} pages/s")
        await crawler.export_to_json(stats_json)
        await crawler.export_to_html_report(html_report)
        print(f"Results: {len(results)} pages → {report}")
        print(f"Stats:   {stats_json}")
        print(f"HTML:    {html_report}")
    finally:
        await crawler.close()
    return 0


def cli_main(argv: Optional[Sequence[str]] = None) -> None:
    raise SystemExit(asyncio.run(async_main(argv)))


if __name__ == "__main__":
    import sys

    # Windows consoles with legacy code pages (cp1251/cp866) cannot encode
    # arrows/emoji — replace unencodable characters instead of crashing.
    for _stream in (sys.stdout, sys.stderr):
        try:
            _stream.reconfigure(errors="replace")
        except AttributeError:
            pass

    _demos = {
        "demo1": demo_day1,
        "demo2": demo_day2,
        "demo34": demo_day3_day4,
        "demo56": demo_day5_day6,
        "demo7": main,
    }
    _choice = sys.argv[1] if len(sys.argv) > 1 else "demo7"
    if _choice not in _demos:
        print(f"Неизвестное демо '{_choice}'. Доступны: {', '.join(_demos)}")
        raise SystemExit(2)
    asyncio.run(_demos[_choice]())
