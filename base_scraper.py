"""Base scraper class with rate limiting, caching, retries, and session management."""

import asyncio
import hashlib
import logging
import random
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Optional

import aiohttp
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

USER_AGENTS = [
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.3 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:123.0) Gecko/20100101 Firefox/123.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:123.0) Gecko/20100101 Firefox/123.0",
]


@dataclass
class CacheEntry:
    data: Any
    timestamp: float
    ttl: float

    @property
    def expired(self) -> bool:
        return time.time() - self.timestamp > self.ttl


class BaseScraper(ABC):
    """Base class for all sports reference scrapers.

    Provides:
    - Async aiohttp session management (__aenter__/__aexit__)
    - Per-domain rate limiting (configurable, default 1 req per 3s)
    - In-memory response cache with TTL (default 1 hour)
    - Retry with exponential backoff (3 attempts)
    - User-Agent rotation
    - BeautifulSoup HTML parsing helpers
    """

    BASE_URL: str = ""  # Override in subclasses

    def __init__(
        self,
        rate_limit_seconds: float = 3.0,
        cache_ttl: float = 3600.0,
        max_retries: int = 3,
    ):
        self.rate_limit_seconds = rate_limit_seconds
        self.cache_ttl = cache_ttl
        self.max_retries = max_retries
        self._session: Optional[aiohttp.ClientSession] = None
        self._cache: dict[str, CacheEntry] = {}
        self._last_request_time: float = 0.0
        self._rate_lock = asyncio.Lock()

    # -- Async context management --

    async def __aenter__(self):
        self._session = aiohttp.ClientSession(
            headers=self._make_headers(),
            timeout=aiohttp.ClientTimeout(total=30),
        )
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self._session:
            await self._session.close()
            self._session = None

    # -- Headers --

    def _make_headers(self) -> dict[str, str]:
        return {
            "User-Agent": random.choice(USER_AGENTS),
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
            "Accept-Encoding": "gzip, deflate, br",
            "Connection": "keep-alive",
        }

    def _rotate_ua(self):
        """Rotate User-Agent on the live session."""
        if self._session:
            self._session.headers["User-Agent"] = random.choice(USER_AGENTS)

    # -- Rate limiting --

    async def _wait_for_rate_limit(self):
        async with self._rate_lock:
            now = time.time()
            elapsed = now - self._last_request_time
            if elapsed < self.rate_limit_seconds:
                wait = self.rate_limit_seconds - elapsed
                logger.debug("Rate limit: sleeping %.2fs", wait)
                await asyncio.sleep(wait)
            self._last_request_time = time.time()

    # -- Caching --

    @staticmethod
    def _cache_key(url: str, params: Optional[dict] = None) -> str:
        raw = url + (str(sorted(params.items())) if params else "")
        return hashlib.sha256(raw.encode()).hexdigest()

    def _get_cached(self, key: str) -> Optional[Any]:
        entry = self._cache.get(key)
        if entry and not entry.expired:
            logger.debug("Cache hit: %s", key[:12])
            return entry.data
        if entry and entry.expired:
            del self._cache[key]
        return None

    def _set_cached(self, key: str, data: Any):
        self._cache[key] = CacheEntry(data=data, timestamp=time.time(), ttl=self.cache_ttl)

    def clear_cache(self):
        self._cache.clear()

    # -- HTTP fetch with retry --

    async def fetch(
        self,
        url: str,
        params: Optional[dict] = None,
        use_cache: bool = True,
    ) -> str:
        """Fetch a URL with rate limiting, caching, and retries. Returns raw HTML."""
        if not self._session:
            raise RuntimeError("Session not initialized. Use 'async with' context manager.")

        key = self._cache_key(url, params)
        if use_cache:
            cached = self._get_cached(key)
            if cached is not None:
                return cached

        last_exc: Optional[Exception] = None
        for attempt in range(1, self.max_retries + 1):
            await self._wait_for_rate_limit()
            self._rotate_ua()
            try:
                logger.info("GET %s (attempt %d/%d)", url, attempt, self.max_retries)
                async with self._session.get(url, params=params) as resp:
                    if resp.status == 429:
                        wait = float(resp.headers.get("Retry-After", 60))
                        logger.warning("429 Too Many Requests — backing off %.0fs", wait)
                        await asyncio.sleep(wait)
                        continue
                    resp.raise_for_status()
                    html = await resp.text()
                    if use_cache:
                        self._set_cached(key, html)
                    return html
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                last_exc = exc
                backoff = (2 ** attempt) + random.uniform(0, 1)
                logger.warning("Request failed (%s), retrying in %.1fs", exc, backoff)
                await asyncio.sleep(backoff)

        raise last_exc or RuntimeError("Fetch failed after retries")

    async def fetch_binary(self, url: str, params: Optional[dict] = None) -> bytes:
        """Fetch binary content (CSV files, etc.)."""
        if not self._session:
            raise RuntimeError("Session not initialized. Use 'async with' context manager.")
        await self._wait_for_rate_limit()
        self._rotate_ua()
        async with self._session.get(url, params=params) as resp:
            resp.raise_for_status()
            return await resp.read()

    # -- Parsing helpers --

    @staticmethod
    def soup(html: str, parser: str = "html.parser") -> BeautifulSoup:
        """Parse HTML into BeautifulSoup."""
        return BeautifulSoup(html, parser)

    @staticmethod
    def parse_table(table_tag, header_row: int = 0) -> list[dict[str, str]]:
        """Parse an HTML <table> into a list of dicts.

        Sports Reference tables often have multi-row headers. ``header_row``
        selects which <tr> inside <thead> to use as column names (0-indexed).
        Rows where every cell is empty are skipped (section dividers).
        """
        if table_tag is None:
            return []

        # Extract headers
        thead = table_tag.find("thead")
        if thead:
            header_rows = thead.find_all("tr")
            if header_row < len(header_rows):
                headers = [
                    th.get("data-stat", th.get_text(strip=True))
                    for th in header_rows[header_row].find_all(["th", "td"])
                ]
            else:
                headers = []
        else:
            # Fallback: first row is header
            first_row = table_tag.find("tr")
            headers = [
                cell.get("data-stat", cell.get_text(strip=True))
                for cell in first_row.find_all(["th", "td"])
            ] if first_row else []

        # Extract body rows
        tbody = table_tag.find("tbody")
        rows_source = tbody.find_all("tr") if tbody else table_tag.find_all("tr")[1:]

        rows: list[dict[str, str]] = []
        for tr in rows_source:
            if tr.get("class") and "thead" in tr.get("class", []):
                continue  # Skip mid-table header repeats
            cells = tr.find_all(["th", "td"])
            if not cells:
                continue
            row = {}
            for i, cell in enumerate(cells):
                col_name = headers[i] if i < len(headers) else f"col_{i}"
                row[col_name] = cell.get_text(strip=True)
            # Skip completely empty rows
            if any(v for v in row.values()):
                rows.append(row)
        return rows

    @staticmethod
    def safe_float(val: str, default: float = 0.0) -> float:
        """Convert a string to float, returning default on failure."""
        if not val or val in ("", "-", "—"):
            return default
        try:
            return float(val.replace(",", ""))
        except (ValueError, TypeError):
            return default

    @staticmethod
    def safe_int(val: str, default: int = 0) -> int:
        if not val or val in ("", "-", "—"):
            return default
        try:
            return int(val.replace(",", ""))
        except (ValueError, TypeError):
            return default

    def url(self, path: str) -> str:
        """Build full URL from relative path."""
        return f"{self.BASE_URL.rstrip('/')}/{path.lstrip('/')}"

    # -- Abstract interface --

    @abstractmethod
    async def scrape(self, *args, **kwargs) -> Any:
        """High-level scrape method. Subclasses define their own signatures."""
        ...

    @abstractmethod
    async def parse(self, html: str, *args, **kwargs) -> Any:
        """Parse raw HTML into structured data."""
        ...
