"""Day 6 tests: JSON / CSV / SQLite storage."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import pytest

from main import AsyncCrawler
from main import CSVStorage, JSONStorage, MultiStorage, SQLiteStorage, standardize_record


SAMPLE = {
    "url": "https://example.com/",
    "title": "Example Domain",
    "text": "Hello world",
    "links": ["https://example.com/a"],
    "metadata": {"description": "demo"},
    "status_code": 200,
}


async def test_json_storage_roundtrip(tmp_path: Path) -> None:
    path = tmp_path / "out.jsonl"
    store = JSONStorage(path, indent=None)
    store._buffer_size = 1
    await store.save(SAMPLE)
    await store.close()

    rows = await store.load_all()
    assert len(rows) == 1
    assert rows[0]["url"] == SAMPLE["url"]
    assert rows[0]["title"] == SAMPLE["title"]
    assert rows[0]["links"] == SAMPLE["links"]
    assert "crawled_at" in rows[0]
    assert await store.count() == 1


async def test_csv_storage_roundtrip(tmp_path: Path) -> None:
    path = tmp_path / "out.csv"
    store = CSVStorage(path)
    store._buffer_size = 1
    await store.save(SAMPLE)
    await store.save({**SAMPLE, "url": "https://example.com/b", "title": "B"})
    await store.close()

    rows = await store.load_all()
    assert len(rows) == 2
    assert rows[0]["title"] == "Example Domain"
    assert rows[1]["url"] == "https://example.com/b"
    assert isinstance(rows[0]["links"], list)


async def test_sqlite_storage_roundtrip(tmp_path: Path) -> None:
    path = tmp_path / "crawler.db"
    store = SQLiteStorage(path, batch_size=1)
    await store.init_db()
    await store.save(SAMPLE)
    await store.save({**SAMPLE, "title": "Updated"})  # upsert same url
    await store.close()

    store2 = SQLiteStorage(path, batch_size=1)
    await store2.init_db()
    rows = await store2.load_all()
    await store2.close()
    assert len(rows) == 1
    assert rows[0]["title"] == "Updated"
    assert rows[0]["links"] == ["https://example.com/a"]


async def test_storage_error_does_not_crash_crawl(tmp_path: Path) -> None:
    class BoomStorage(JSONStorage):
        """Realistic failure: records buffer fine, but every disk write fails."""

        async def _flush_unlocked(self) -> None:
            if self._buffer:
                raise OSError("disk full")

    storage = BoomStorage(tmp_path / "x.jsonl")
    storage._buffer_size = 1  # force a write attempt on every save
    crawler = AsyncCrawler(
        max_concurrent=1,
        respect_robots=False,
        requests_per_second=100,
        min_delay=0,
        max_retries=0,
        max_depth=0,
        storage=storage,
    )

    async def fake_parse(url: str):
        return {
            "url": url,
            "title": "T",
            "text": "body",
            "text_length": 4,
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
            "status_code": 200,
        }

    with patch.object(crawler, "fetch_and_parse", side_effect=fake_parse):
        results = await crawler.crawl(
            start_urls=["https://example.com/"],
            max_pages=1,
            max_depth=0,
        )

    await crawler.close()
    assert len(results) == 1
    assert crawler._storage_errors >= 1


async def test_multi_storage_and_standardize(tmp_path: Path) -> None:
    js = JSONStorage(tmp_path / "a.jsonl")
    js._buffer_size = 1
    csv = CSVStorage(tmp_path / "a.csv")
    csv._buffer_size = 1
    db = SQLiteStorage(tmp_path / "a.db", batch_size=1)
    await db.init_db()
    multi = MultiStorage([js, csv, db])

    record = standardize_record(SAMPLE)
    await multi.save(record)
    await multi.close()

    assert await js.count() == 1
    assert await csv.count() == 1
    assert await db.count() == 1


async def test_crawler_persists_on_crawl(tmp_path: Path) -> None:
    store = JSONStorage(tmp_path / "crawl.jsonl")
    store._buffer_size = 1
    crawler = AsyncCrawler(
        max_concurrent=1,
        respect_robots=False,
        requests_per_second=100,
        min_delay=0,
        max_retries=0,
        max_depth=0,
        storage=store,
    )

    async def fake_parse(url: str):
        return {
            "url": url,
            "title": "Home",
            "text": "hi",
            "text_length": 2,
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
            "status_code": 200,
        }

    with patch.object(crawler, "fetch_and_parse", side_effect=fake_parse):
        await crawler.crawl(start_urls=["https://example.com/"], max_pages=1, max_depth=0)

    await crawler.close()
    rows = await store.load_all()
    assert len(rows) == 1
    assert rows[0]["title"] == "Home"
