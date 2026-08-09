"""Helper utilities: logging, timing, URL filters, config loading."""

from __future__ import annotations

import json
import logging
import re
import time
from contextlib import contextmanager
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Iterable, Iterator, Optional, Union
from urllib.parse import urldefrag, urlparse, urlunparse


def setup_logging(
    level: Union[int, str] = logging.INFO,
    *,
    log_file: Optional[str | Path] = None,
    max_bytes: int = 1_000_000,
    backup_count: int = 3,
    force: bool = False,
) -> logging.Logger:
    """Configure crawler logger for console and optional rotating file."""
    logger = logging.getLogger("async_crawler")
    if isinstance(level, str):
        level = getattr(logging, level.upper(), logging.INFO)

    if force or not logger.handlers:
        if force:
            for h in list(logger.handlers):
                logger.removeHandler(h)
                h.close()

        fmt = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        console = logging.StreamHandler()
        console.setFormatter(fmt)
        logger.addHandler(console)

        if log_file:
            path = Path(log_file)
            path.parent.mkdir(parents=True, exist_ok=True)
            file_handler = RotatingFileHandler(
                path,
                maxBytes=max_bytes,
                backupCount=backup_count,
                encoding="utf-8",
            )
            file_handler.setFormatter(fmt)
            logger.addHandler(file_handler)

    logger.setLevel(level)
    logger.propagate = False
    return logger


@contextmanager
def timer() -> Iterator[dict[str, float]]:
    """Context manager that records elapsed seconds in ``result['elapsed']``.

    ``result['elapsed']`` is live while the block runs (time so far) and is
    frozen to the total at exit.
    """
    start = time.perf_counter()

    class _LiveElapsed(dict):
        _frozen = False

        def __getitem__(self, key):
            if key == "elapsed" and not self._frozen:
                return time.perf_counter() - start
            return dict.__getitem__(self, key)

    result = _LiveElapsed(elapsed=0.0)
    try:
        yield result
    finally:
        result._frozen = True
        dict.__setitem__(result, "elapsed", time.perf_counter() - start)


def format_progress(
    *,
    done: int,
    total: int,
    failed: int,
    queue: int,
    active: int,
    elapsed: float,
) -> str:
    """Single-line progress with percent, speed and ETA."""
    elapsed = max(elapsed, 1e-9)
    speed = done / elapsed
    pct = (100.0 * done / total) if total > 0 else 0.0
    remaining = max(total - done, 0)
    eta = (remaining / speed) if speed > 0 else 0.0
    bar_len = 20
    filled = int(bar_len * done / total) if total > 0 else 0
    bar = "█" * filled + "░" * (bar_len - filled)
    return (
        f"[{bar}] {pct:5.1f}% | done={done}/{total} fail={failed} "
        f"queue={queue} active={active} | {speed:.2f} p/s | ETA {eta:.0f}s"
    )


def normalize_url(url: str) -> str:
    """Strip fragment and normalize trivial trailing differences."""
    url, _frag = urldefrag(url.strip())
    parsed = urlparse(url)
    path = parsed.path or "/"
    cleaned = parsed._replace(fragment="", path=path)
    return urlunparse(cleaned)


def domain_of(url: str) -> str:
    return urlparse(url).netloc.lower()


def is_valid_http_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
    except Exception:
        return False
    return parsed.scheme in {"http", "https"} and bool(parsed.netloc)


class URLFilter:
    """Decide whether a discovered URL should be enqueued."""

    def __init__(
        self,
        *,
        same_domain_only: bool = False,
        allowed_domains: Optional[set[str]] = None,
        include_patterns: Optional[Iterable[str]] = None,
        exclude_patterns: Optional[Iterable[str]] = None,
    ) -> None:
        self.same_domain_only = same_domain_only
        self.allowed_domains = {d.lower() for d in (allowed_domains or set())}
        self.include = [re.compile(p) for p in (include_patterns or [])]
        self.exclude = [re.compile(p) for p in (exclude_patterns or [])]

    def seed_domains(self, start_urls: Iterable[str]) -> None:
        for url in start_urls:
            self.allowed_domains.add(domain_of(url))

    def allow(self, url: str, *, from_url: Optional[str] = None) -> bool:
        parsed = urlparse(url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            return False

        host = parsed.netloc.lower()
        if self.same_domain_only:
            if self.allowed_domains and host not in self.allowed_domains:
                return False
            if from_url and host != domain_of(from_url):
                if host not in self.allowed_domains:
                    return False

        if self.exclude and any(p.search(url) for p in self.exclude):
            return False
        if self.include and not any(p.search(url) for p in self.include):
            return False
        return True


DEFAULT_CONFIG: dict[str, Any] = {
    "start_urls": ["https://example.com"],
    "sitemaps": [],
    "max_pages": 50,
    "max_depth": 2,
    "max_concurrent": 5,
    "max_per_domain": 2,
    "requests_per_second": 2.0,
    "min_delay": 0.2,
    "jitter": 0.1,
    "respect_robots": True,
    "same_domain_only": True,
    "include_patterns": [],
    "exclude_patterns": [r"\.(pdf|zip|jpg|png|gif)(\?|$)"],
    "max_retries": 3,
    "user_agent": "AsyncCrawlerBot/1.0",
    "output_dir": "output",
    "storage": {
        "json": True,
        "csv": True,
        "sqlite": True,
    },
    "logging": {
        "level": "INFO",
        "file": "logs/crawler.log",
    },
}


def read_config_file(path: str | Path) -> dict[str, Any]:
    """Parse a YAML/JSON config file into a raw dict (no defaults applied)."""
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"Config not found: {path}")

    text = path.read_text(encoding="utf-8")
    suffix = path.suffix.lower()
    if suffix in {".yaml", ".yml"}:
        try:
            import yaml
        except ImportError as exc:
            raise ImportError("PyYAML required for YAML configs: pip install pyyaml") from exc
        data = yaml.safe_load(text) or {}
    elif suffix == ".json":
        data = json.loads(text)
    else:
        try:
            data = json.loads(text)
        except json.JSONDecodeError:
            import yaml

            data = yaml.safe_load(text) or {}

    if not isinstance(data, dict):
        raise ValueError("Config root must be a mapping/object")
    return data


def load_config(path: str | Path | None = None) -> dict[str, Any]:
    """Load config from YAML or JSON; merge over defaults."""
    logger = setup_logging()
    cfg = dict(DEFAULT_CONFIG)
    if path is None:
        return cfg

    data = read_config_file(path)
    cfg.update({k: v for k, v in data.items() if v is not None})
    for key in ("storage", "logging"):
        if key in data and isinstance(data[key], dict):
            merged = dict(DEFAULT_CONFIG[key])
            merged.update(data[key])
            cfg[key] = merged

    logger.info("⚙️  loaded config from %s", path)
    return cfg


def save_example_config(path: str | Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        import yaml

        path.write_text(
            yaml.safe_dump(DEFAULT_CONFIG, allow_unicode=True, sort_keys=False),
            encoding="utf-8",
        )
    except ImportError:
        path.write_text(json.dumps(DEFAULT_CONFIG, ensure_ascii=False, indent=2), encoding="utf-8")
    return path
