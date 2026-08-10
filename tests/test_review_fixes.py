"""Regression tests for review fixes: max_pages, storage locks, APIs, save_path."""

from __future__ import annotations

import asyncio
import inspect
import json
import time
from pathlib import Path
from unittest.mock import patch
from urllib.robotparser import RobotFileParser

import pytest

from main import (
    AdvancedCrawler,
    AsyncCrawler,
    CrawlerQueue,
    CrawlerStats,
    CSVStorage,
    DataStorage,
    FetchResult,
    FetchStatus,
    JSONStorage,
    RateLimiter,
    RobotsParser,
    SitemapParser,
    SQLiteStorage,
    build_parser,
    resolve_cli_config,
    standardize_record,
)


def _page(url: str, links: list[str] | None = None, **extra) -> dict:
    """Minimal parsed-page dict as produced by fetch_and_parse."""
    links = links or []
    page = {
        "url": url,
        "title": "T",
        "text": "body",
        "text_length": 4,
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
    page.update(extra)
    return page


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


# ---------------------------------------------------------------------------
# Second review round
# ---------------------------------------------------------------------------


async def test_workers_survive_slow_page_processing() -> None:
    """
    Workers must not exit while another worker is still processing a page:
    a slow parse/persist can still enqueue new links afterwards, and crawling
    of those links must stay parallel.
    """
    crawler = AsyncCrawler(
        max_concurrent=3,
        max_depth=2,
        respect_robots=False,
        requests_per_second=1000,
        min_delay=0,
        jitter=0,
        max_retries=0,
    )

    calls = 0
    in_parallel = 0
    max_parallel = 0

    async def fake_parse(url: str):
        nonlocal calls, in_parallel, max_parallel
        calls += 1
        first = calls == 1
        in_parallel += 1
        max_parallel = max(max_parallel, in_parallel)
        # First page is slow (longer than the idle-exit window of ~0.9s);
        # only after it finishes do new links appear.
        await asyncio.sleep(1.2 if first else 0.4)
        in_parallel -= 1
        links = (
            [f"https://example.com/p{i}" for i in range(4)] if first else []
        )
        return _page(url, links)

    with patch.object(crawler, "fetch_and_parse", side_effect=fake_parse):
        results = await crawler.crawl(
            start_urls=["https://example.com/"],
            max_pages=10,
            max_depth=2,
            same_domain_only=True,
        )
    await crawler.close()

    assert len(results) == 5  # start page + 4 links
    # The 4 link pages must have been fetched in parallel by surviving workers.
    assert max_parallel >= 2


async def test_failed_status_codes_counted_in_stats() -> None:
    crawler = AsyncCrawler(
        max_concurrent=2,
        max_depth=0,
        respect_robots=False,
        requests_per_second=1000,
        min_delay=0,
        jitter=0,
        max_retries=0,
    )

    async def fake_parse(url: str):
        if url.endswith("/missing"):
            return _page(
                url,
                error="PermanentError: HTTP 404",
                status_code=404,
                content_type=None,
            )
        return _page(url)

    with patch.object(crawler, "fetch_and_parse", side_effect=fake_parse):
        await crawler.crawl(
            start_urls=["https://example.com/ok", "https://example.com/missing"],
            max_pages=10,
            max_depth=0,
        )
    await crawler.close()

    assert crawler.failed_status_codes == {"https://example.com/missing": 404}

    stats = CrawlerStats()
    stats.merge_from_crawler(crawler)
    assert stats.status_codes[404] == 1
    assert stats.status_codes[200] == 1


async def test_robots_checked_for_rotated_user_agent() -> None:
    """robots.txt must be evaluated for the UA actually sent with the request."""
    crawler = AsyncCrawler(
        respect_robots=True,
        rotate_user_agent=True,
        user_agents=["BadBot/1.0"],
        requests_per_second=1000,
        min_delay=0,
        jitter=0,
        max_retries=0,
    )

    rules = "User-agent: BadBot\nDisallow: /\n\nUser-agent: *\nAllow: /\n"
    rp = RobotFileParser()
    rp.parse(rules.splitlines())
    # Preload robots cache so no network fetch happens; the request itself is
    # blocked before any HTTP call is made.
    crawler.robots._parsers["example.com"] = rp

    # Sanity: the default UA is allowed, only BadBot is disallowed.
    assert crawler.robots.can_fetch("https://example.com/page", "AsyncCrawlerBot")

    with patch.object(crawler, "_pick_user_agent", return_value="BadBot/1.0"):
        result = await crawler._fetch_once("https://example.com/page")

    assert result.error == "Blocked by robots.txt"
    await crawler.close()


async def test_content_type_taken_from_response() -> None:
    crawler = AsyncCrawler(respect_robots=False, max_retries=0)

    async def fake_json(url: str) -> FetchResult:
        return FetchResult(
            url=url,
            status=FetchStatus.SUCCESS,
            content='{"a": 1}',
            status_code=200,
            content_type="application/json",
        )

    with patch.object(crawler, "fetch_url_detailed", side_effect=fake_json):
        page = await crawler.fetch_and_parse("https://api.example.com/data")

    # Non-HTML responses keep the real content type and are NOT parsed as HTML.
    assert page["content_type"] == "application/json"
    assert page["error"] is None
    assert page["text"] == '{"a": 1}'
    assert page["links"] == []

    async def fake_html(url: str) -> FetchResult:
        return FetchResult(
            url=url,
            status=FetchStatus.SUCCESS,
            content="<html><head><title>Hi</title></head><body>x</body></html>",
            status_code=200,
            content_type="text/html",
        )

    with patch.object(crawler, "fetch_url_detailed", side_effect=fake_html):
        page = await crawler.fetch_and_parse("https://example.com/")

    assert page["content_type"] == "text/html"
    assert page["title"] == "Hi"
    await crawler.close()


async def test_timer_elapsed_is_live_inside_block() -> None:
    """
    ``t['elapsed']`` must reflect time-so-far when read inside the block
    (fetch logs and FetchResult.elapsed_seconds rely on this), and the final
    value after the block must be >= the inside reading.
    """
    from utils import timer

    with timer() as t:
        await asyncio.sleep(0.05)
        inside = t["elapsed"]
    assert inside >= 0.04, f"live elapsed was {inside:.4f}s, expected ~0.05s"
    assert t["elapsed"] >= inside


async def test_json_storage_indented_output_readable(tmp_path: Path) -> None:
    """With indent set, records span multiple lines but load_all/count still work."""
    store = JSONStorage(tmp_path / "pretty.json", indent=2)
    for i in range(7):
        await store.save(
            {
                "url": f"https://example.com/{i}",
                "title": f"T{i}",
                "text": "x",
                "links": [],
                "metadata": {"i": i},
                "status_code": 200,
            }
        )
    await store.close()

    raw = (tmp_path / "pretty.json").read_text(encoding="utf-8")
    assert raw.count("\n") > 7  # actually pretty-printed

    rows = await store.load_all()
    assert len(rows) == 7
    assert {r["url"] for r in rows} == {f"https://example.com/{i}" for i in range(7)}
    assert await store.count() == 7


# ---------------------------------------------------------------------------
# Third review round
# ---------------------------------------------------------------------------


async def test_robots_fetch_rate_limited_and_cached_once() -> None:
    """
    robots.txt must be downloaded through the rate limiter / semaphores and
    only once per domain even when many workers race on a cold cache.
    """
    crawler = AsyncCrawler(
        respect_robots=True,
        requests_per_second=1000,
        min_delay=0,
        jitter=0,
        max_retries=0,
    )

    events: list[str] = []
    orig_acquire = crawler.rate_limiter.acquire

    async def counting_acquire(domain=None):
        events.append("rate_acquire")
        return await orig_acquire(domain)

    async def fake_fetch_robots(url, session=None):
        events.append("fetch_robots")
        await asyncio.sleep(0.05)  # widen the race window
        rp = RobotFileParser()
        rp.parse([])
        crawler.robots._parsers["example.com"] = rp
        return {"domain": "example.com", "ok": True, "text": "", "cached": False}

    crawler.rate_limiter.acquire = counting_acquire
    crawler.robots.fetch_robots = fake_fetch_robots

    await asyncio.gather(
        *[crawler._ensure_robots("https://example.com/page") for _ in range(5)]
    )
    await crawler.close()

    assert events.count("fetch_robots") == 1, "robots.txt downloaded more than once"
    assert events.count("rate_acquire") == 1, "robots fetch bypassed the rate limiter"
    assert events.index("rate_acquire") < events.index("fetch_robots")


class _FlakyBufferedStorage(DataStorage):
    """Mimics real backends: buffers records, first N writes fail, data re-buffered."""

    def __init__(self, fail_writes: int) -> None:
        self.buffer: list[dict] = []
        self.written: list[dict] = []
        self.fail_writes = fail_writes

    async def save(self, data: dict) -> None:
        self.buffer.append(data)
        await self.flush()

    async def flush(self) -> None:
        if not self.buffer:
            return
        if self.fail_writes > 0:
            self.fail_writes -= 1
            raise IOError("disk full")
        self.written.extend(self.buffer)
        self.buffer.clear()

    async def close(self) -> None:
        await self.flush()


async def test_persist_retries_failed_writes() -> None:
    """A transient write failure must be retried, not just logged and dropped."""
    storage = _FlakyBufferedStorage(fail_writes=2)
    crawler = AsyncCrawler(
        max_concurrent=1,
        max_depth=0,
        respect_robots=False,
        requests_per_second=1000,
        min_delay=0,
        jitter=0,
        max_retries=0,
        storage=storage,
    )

    async def fake_parse(url: str):
        return _page(url)

    with patch.object(crawler, "fetch_and_parse", side_effect=fake_parse):
        results = await crawler.crawl(
            start_urls=["https://example.com/"], max_pages=1, max_depth=0
        )
    await crawler.close()

    assert len(results) == 1
    assert [r["url"] for r in storage.written] == ["https://example.com/"]
    assert crawler._storage_errors == 0, "write succeeded on retry — not an error"


def test_crawler_constructible_without_event_loop() -> None:
    """Day 1 API: AsyncCrawler() must work in plain sync code (no running loop)."""
    crawler = AsyncCrawler(max_concurrent=2, respect_robots=False)
    assert crawler._session is None  # created lazily on first use

    async def use_and_close() -> None:
        session = await crawler._ensure_session()
        assert not session.closed
        await crawler.close()
        with pytest.raises(RuntimeError):
            await crawler._ensure_session()

    asyncio.run(use_and_close())


def test_cli_sitemap_only_does_not_add_default_start_url(tmp_path: Path) -> None:
    parser = build_parser()

    # --sitemap alone: no implicit https://example.com
    args = parser.parse_args(["--sitemap", "https://site.example/sitemap.xml"])
    cfg = resolve_cli_config(args)
    assert cfg["start_urls"] == []
    assert cfg["sitemaps"] == ["https://site.example/sitemap.xml"]

    # --urls still wins
    args = parser.parse_args(
        ["--urls", "https://a.example", "--sitemap", "https://site.example/sitemap.xml"]
    )
    assert resolve_cli_config(args)["start_urls"] == ["https://a.example"]

    # no flags at all: default start URL is kept (demo behaviour)
    assert resolve_cli_config(parser.parse_args([]))["start_urls"] == [
        "https://example.com"
    ]

    # config file with explicit start_urls + --sitemap: file URLs are honoured
    cfg_file = tmp_path / "cfg.json"
    cfg_file.write_text(
        json.dumps({"start_urls": ["https://b.example"]}), encoding="utf-8"
    )
    args = parser.parse_args(
        ["--config", str(cfg_file), "--sitemap", "https://site.example/sitemap.xml"]
    )
    assert resolve_cli_config(args)["start_urls"] == ["https://b.example"]


# ---------------------------------------------------------------------------
# Fourth review round
# ---------------------------------------------------------------------------


async def test_sitemap_seed_goes_through_crawler_pipeline(tmp_path: Path) -> None:
    """Sitemap downloads must use the crawler's polite fetch pipeline
    (rate limiter, robots, retries), not a raw session.get()."""
    xml = (
        '<?xml version="1.0"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        "<url><loc>https://site.example/a</loc></url>"
        "<url><loc>https://site.example/b</loc></url>"
        "</urlset>"
    )
    cfg = {
        "output_dir": str(tmp_path),
        "storage": {"json": False, "csv": False, "sqlite": False},
        "respect_robots": False,
        "requests_per_second": 1000,
        "min_delay": 0,
        "jitter": 0,
        "max_retries": 0,
    }
    adv = AdvancedCrawler(config=cfg)
    fetched: list[str] = []

    async def fake_detailed(url: str) -> FetchResult:
        fetched.append(url)
        return FetchResult(
            url=url,
            status=FetchStatus.SUCCESS,
            content=xml,
            status_code=200,
            content_type="application/xml",
        )

    with patch.object(adv.crawler, "fetch_url_detailed", side_effect=fake_detailed):
        urls = await adv._seed_from_sitemaps(["https://site.example/sitemap.xml"])
    await adv.close()

    assert fetched == ["https://site.example/sitemap.xml"]
    assert urls == ["https://site.example/a", "https://site.example/b"]


async def test_crawl_delay_applies_to_very_next_request() -> None:
    """Crawl-delay parsed from robots.txt must delay the first page request
    made right after robots.txt, not only later ones."""
    rl = RateLimiter(requests_per_second=1000, min_delay=0, jitter=0)

    await rl.acquire("example.com")  # the robots.txt request itself
    rl.set_domain_min_delay("example.com", 0.3)  # Crawl-delay learned afterwards

    t0 = time.monotonic()
    await rl.acquire("example.com")  # first page request
    waited = time.monotonic() - t0
    assert waited >= 0.25, f"first page after robots waited only {waited:.3f}s"


async def test_queue_add_url_is_synchronous_and_wakes_waiters() -> None:
    """Day 3 spec: add_url(url, priority=0) is a plain method, not a coroutine,
    and it must still wake consumers blocked in get_next(wait=True)."""
    q = CrawlerQueue()
    assert not inspect.iscoroutinefunction(q.add_url)

    consumer = asyncio.create_task(q.get_next(wait=True, timeout=2.0))
    await asyncio.sleep(0.05)  # let the consumer start waiting

    assert q.add_url("https://example.com/x", priority=1) is True  # no await
    assert await consumer == "https://example.com/x"

    # dedup still works while a URL is pending / after it is marked processed
    assert q.add_url("https://example.com/y") is True
    assert q.add_url("https://example.com/y") is False
    q.mark_processed("https://example.com/x")
    assert q.add_url("https://example.com/x") is False
