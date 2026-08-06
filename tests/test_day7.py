"""Day 7 tests: sitemap, stats, config, AdvancedCrawler, CLI."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest

from utils import DEFAULT_CONFIG, load_config
from main import SitemapParser
from main import CrawlerStats
from main import AdvancedCrawler


URLSET = """<?xml version="1.0" encoding="UTF-8"?>
<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <url><loc>https://example.com/</loc></url>
  <url><loc>https://example.com/about</loc></url>
</urlset>
"""

INDEX = """<?xml version="1.0" encoding="UTF-8"?>
<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
  <sitemap><loc>https://example.com/sitemap-pages.xml</loc></sitemap>
</sitemapindex>
"""


def test_parse_urlset_offline() -> None:
    pages, nested = SitemapParser().parse_xml_offline(URLSET)
    assert nested == []
    assert "https://example.com/" in pages
    assert "https://example.com/about" in pages


def test_parse_sitemap_index_offline() -> None:
    pages, nested = SitemapParser().parse_xml_offline(INDEX)
    assert pages == []
    assert nested == ["https://example.com/sitemap-pages.xml"]


async def test_fetch_sitemap_recursive() -> None:
    parser = SitemapParser(max_sitemaps=5)

    class FakeResp:
        def __init__(self, text: str, status: int = 200):
            self.status = status
            self._text = text

        async def text(self):
            return self._text

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

    class FakeSession:
        def get(self, url):
            if url.endswith("sitemap-index.xml"):
                return FakeResp(INDEX)
            return FakeResp(URLSET)

    urls = await parser.fetch_sitemap("https://example.com/sitemap-index.xml", FakeSession())
    assert "https://example.com/" in urls
    assert "https://example.com/about" in urls


async def test_crawler_stats_export(tmp_path: Path) -> None:
    stats = CrawlerStats()
    stats.start()
    stats.record_success("https://a.test/1", 200)
    stats.record_success("https://a.test/2", 200)
    stats.record_failure("https://b.test/x", "HTTP 404", 404)
    stats.finish()

    data = stats.get_stats()
    assert data["total_pages"] == 3
    assert data["successful"] == 2
    assert data["failed"] == 1
    assert data["status_codes"]["200"] == 2
    assert data["top_domains"][0]["domain"] in {"a.test", "b.test"}

    jpath = await stats.export_to_json(tmp_path / "s.json")
    hpath = await stats.export_to_html_report(tmp_path / "r.html")
    assert jpath.exists()
    assert "total_pages" in jpath.read_text(encoding="utf-8")
    html = hpath.read_text(encoding="utf-8")
    assert "Crawler Report" in html
    assert "a.test" in html or "b.test" in html


def test_load_config_yaml(tmp_path: Path) -> None:
    path = tmp_path / "c.yaml"
    path.write_text(
        "start_urls:\n  - https://example.com\nmax_pages: 7\nrespect_robots: false\n",
        encoding="utf-8",
    )
    cfg = load_config(path)
    assert cfg["max_pages"] == 7
    assert cfg["respect_robots"] is False
    assert cfg["start_urls"] == ["https://example.com"]
    assert "max_concurrent" in cfg  # defaults preserved


def test_load_config_json(tmp_path: Path) -> None:
    path = tmp_path / "c.json"
    path.write_text(json.dumps({"max_depth": 4, "start_urls": ["https://x.test"]}), encoding="utf-8")
    cfg = load_config(path)
    assert cfg["max_depth"] == 4
    assert cfg["start_urls"] == ["https://x.test"]


async def test_advanced_crawler_crawl_mocked(tmp_path: Path) -> None:
    cfg = dict(DEFAULT_CONFIG)
    cfg.update(
        {
            "start_urls": ["https://example.com/"],
            "max_pages": 1,
            "max_depth": 0,
            "respect_robots": False,
            "requests_per_second": 100,
            "min_delay": 0,
            "jitter": 0,
            "output_dir": str(tmp_path / "out"),
            "storage": {"json": True, "csv": False, "sqlite": False},
            "logging": {"level": "WARNING", "file": str(tmp_path / "t.log")},
        }
    )
    adv = AdvancedCrawler(config=cfg)

    async def fake_crawl(*args, **kwargs):
        adv.crawler.processed_urls["https://example.com/"] = {
            "url": "https://example.com/",
            "title": "Example",
            "status_code": 200,
        }
        adv.crawler.failed_urls.clear()
        adv.crawler._crawl_start = adv.crawler._crawl_start or 0.0
        return list(adv.crawler.processed_urls.values())

    with patch.object(adv.crawler, "crawl", side_effect=fake_crawl):
        results = await adv.crawl()

    stats = adv.get_stats()
    assert len(results) == 1
    assert stats["successful"] == 1
    await adv.export_to_html_report(tmp_path / "report.html")
    await adv.close()


async def test_cli_parser() -> None:
    from main import build_parser

    args = build_parser().parse_args(
        ["--urls", "https://example.com", "--max-pages", "10", "--rate-limit", "2.5"]
    )
    assert args.urls == ["https://example.com"]
    assert args.max_pages == 10
    assert args.requests_per_second == 2.5


async def test_perf_parallel_vs_sequential_mock() -> None:
    """Lightweight scalability check: parallel gather beats sequential sleeps."""
    import asyncio
    import time

    async def work(_: int) -> None:
        await asyncio.sleep(0.02)

    n = 20
    t0 = time.perf_counter()
    for i in range(n):
        await work(i)
    seq = time.perf_counter() - t0

    t0 = time.perf_counter()
    await asyncio.gather(*[work(i) for i in range(n)])
    par = time.perf_counter() - t0

    assert par < seq * 0.5
