"""Data models and error taxonomy for the async web crawler."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class FetchStatus(str, Enum):
    """Outcome of a single URL fetch attempt."""

    SUCCESS = "success"
    CLIENT_ERROR = "client_error"
    TIMEOUT = "timeout"
    HTTP_ERROR = "http_error"
    UNKNOWN_ERROR = "unknown_error"


@dataclass
class FetchResult:
    """Structured result of fetching one URL."""

    url: str
    status: FetchStatus
    content: Optional[str] = None
    status_code: Optional[int] = None
    error: Optional[str] = None
    elapsed_seconds: float = 0.0
    content_type: Optional[str] = None

    @property
    def ok(self) -> bool:
        return self.status == FetchStatus.SUCCESS


@dataclass
class CrawlStats:
    """Aggregate counters for a batch crawl run."""

    total: int = 0
    success: int = 0
    failed: int = 0
    elapsed_seconds: float = 0.0
    details: list[FetchResult] = field(default_factory=list)

    def add(self, result: FetchResult) -> None:
        self.details.append(result)
        self.total += 1
        if result.ok:
            self.success += 1
        else:
            self.failed += 1


@dataclass
class ParsedPage:
    """Structured page data produced by HTMLParser."""

    url: str
    title: str = ""
    text: str = ""
    links: list[str] = field(default_factory=list)
    metadata: dict = field(default_factory=dict)
    images: list[dict] = field(default_factory=list)
    headings: list[dict] = field(default_factory=list)
    tables: list = field(default_factory=list)
    lists: list = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    error: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "url": self.url,
            "title": self.title,
            "text": self.text,
            "text_length": len(self.text),
            "links": self.links,
            "links_count": len(self.links),
            "metadata": self.metadata,
            "images": self.images,
            "images_count": len(self.images),
            "headings": self.headings,
            "tables": self.tables,
            "lists": self.lists,
            "warnings": self.warnings,
            "error": self.error,
        }

    def summary(self) -> dict:
        """Compact view for demos / logging."""
        return {
            "url": self.url,
            "title": self.title,
            "text_length": len(self.text),
            "links_count": len(self.links),
            "links": self.links[:10],
            "images_count": len(self.images),
            "headings_count": len(self.headings),
            "tables_count": len(self.tables),
            "lists_count": len(self.lists),
            "error": self.error,
        }


# --- Error taxonomy ---


class CrawlerError(Exception):
    """Base crawler error."""

    retryable: bool = False

    def __init__(self, message: str, *, url: str = "", status_code: Optional[int] = None) -> None:
        super().__init__(message)
        self.url = url
        self.status_code = status_code
        self.message = message


class TransientError(CrawlerError):
    """Temporary failures worth retrying (timeouts, 429, 503, 500…)."""

    retryable = True


class NetworkError(CrawlerError):
    """Network-level failures (DNS, connection refused, etc.)."""

    retryable = True


class PermanentError(CrawlerError):
    """Non-retryable failures (404, 403, 401, robots block)."""

    retryable = False


class ParseError(CrawlerError):
    """HTML / content parsing failures."""

    retryable = False
