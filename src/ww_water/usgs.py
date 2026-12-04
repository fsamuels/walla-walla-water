"""Client for the USGS Water Data OGC API (daily values collection).

Docs: https://api.waterdata.usgs.gov/ogcapi/v0/
The legacy waterservices.usgs.gov APIs are being decommissioned in Q1 2027, so this
project targets the modern OGC API - Features endpoints from the start.

Responses are GeoJSON FeatureCollections. Pagination follows the standard OGC
`links` array entry with rel="next".
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any, Self

import httpx

log = logging.getLogger(__name__)

DAILY_COLLECTION = "daily"
DEFAULT_PAGE_SIZE = 10_000
RETRY_STATUSES = {429, 500, 502, 503, 504}


@dataclass(frozen=True)
class DailyQuery:
    monitoring_location_id: str
    parameter_code: str
    statistic_id: str
    # Exactly one of these is normally set:
    #   datetime       -> observation-date window, e.g. "2015-10-01/.." (backfill)
    #   last_modified  -> record refresh window, e.g. "2026-12-01T00:00:00Z/.." (incremental)
    datetime: str | None = None
    last_modified: str | None = None
    limit: int = DEFAULT_PAGE_SIZE

    def params(self) -> dict[str, Any]:
        p: dict[str, Any] = {
            "f": "json",
            "monitoring_location_id": self.monitoring_location_id,
            "parameter_code": self.parameter_code,
            "statistic_id": self.statistic_id,
            "limit": self.limit,
        }
        if self.datetime:
            p["datetime"] = self.datetime
        if self.last_modified:
            p["last_modified"] = self.last_modified
        return p


class USGSClient:
    def __init__(
        self,
        base_url: str,
        api_key: str | None = None,
        *,
        transport: httpx.BaseTransport | None = None,
        max_retries: int = 4,
        backoff_seconds: float = 2.0,
        timeout: float = 60.0,
    ) -> None:
        headers = {"User-Agent": "ww-water-pipeline/0.1 (+https://github.com/fsamuels)"}
        if api_key:
            headers["X-Api-Key"] = api_key
        self._client = httpx.Client(
            base_url=base_url.rstrip("/") + "/",
            headers=headers,
            timeout=timeout,
            transport=transport,
            follow_redirects=True,
        )
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _get(self, url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        for attempt in range(self.max_retries + 1):
            try:
                resp = self._client.get(url, params=params)
            except httpx.TransportError as e:
                if attempt == self.max_retries:
                    raise
                log.warning("transport error %s, retrying (%d)", e, attempt + 1)
            else:
                if resp.status_code not in RETRY_STATUSES:
                    resp.raise_for_status()
                    return resp.json()
                if attempt == self.max_retries:
                    resp.raise_for_status()
                log.warning("HTTP %s from USGS, retrying (%d)", resp.status_code, attempt + 1)
                retry_after = resp.headers.get("Retry-After")
                if retry_after and retry_after.isdigit():
                    time.sleep(int(retry_after))
                    continue
            time.sleep(self.backoff_seconds * (2**attempt))
        raise RuntimeError("unreachable")

    def iter_daily_pages(self, query: DailyQuery) -> Iterator[dict[str, Any]]:
        """Yield each raw FeatureCollection page for a query, following rel=next links."""
        url: str | None = f"collections/{DAILY_COLLECTION}/items"
        params: dict[str, Any] | None = query.params()
        while url:
            page = self._get(url, params)
            yield page
            url = next_link(page)
            params = None  # the next link already carries the full query string


def next_link(page: dict[str, Any]) -> str | None:
    for link in page.get("links", []):
        if link.get("rel") == "next" and link.get("href"):
            return link["href"]
    return None
