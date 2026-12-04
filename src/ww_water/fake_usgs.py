"""A small in-process fake of the USGS daily-values OGC endpoint.

Used by the test suite and by `ww-water ingest --fake` so CI (and anyone without
network access) can run the whole pipeline end to end. The data is SYNTHETIC: a
seasonal snowmelt-shaped hydrograph per site with noise, a few deliberately missing
days, and provisional records that can be "approved" later with a revised value.
It is not real streamflow and must never be presented as such.
"""

from __future__ import annotations

import math
import random
from datetime import UTC, date, datetime, timedelta
from urllib.parse import parse_qs, urlencode, urlparse

import httpx

SITE_SCALE = {"USGS-14017000": 180.0, "USGS-14018500": 420.0, "USGS-14013000": 90.0}
SITE_COORDS = {
    "USGS-14017000": (-118.4103, 46.2729),
    "USGS-14018500": (-118.7297, 46.0276),
    "USGS-14013000": (-118.1175, 46.0081),
}


class FakeUSGS:
    def __init__(
        self,
        start: date = date(2025, 10, 1),
        end: date = date(2025, 12, 31),
        provisional_days: int = 30,
        missing_every: int = 37,
        seed: int = 7,
    ) -> None:
        self.start, self.end = start, end
        self.provisional_days = provisional_days
        self.missing_every = missing_every
        self.seed = seed
        self.loaded_at = datetime(2026, 1, 1, 12, tzinfo=UTC)
        self.revised_at: datetime | None = None
        self.requests: list[httpx.Request] = []

    # ---- data -----------------------------------------------------------------
    def approve_provisional(self, at: datetime) -> None:
        """Simulate USGS reviewing provisional data: values shift, status flips, last_modified bumps."""
        self.revised_at = at

    def _records(self, site: str) -> list[dict]:
        rng = random.Random(f"{self.seed}-{site}")
        scale = SITE_SCALE.get(site, 100.0)
        cutoff = self.end - timedelta(days=self.provisional_days)
        recs, d, i = [], self.start, 0
        while d <= self.end:
            i += 1
            if self.missing_every and i % self.missing_every == 0:
                d += timedelta(days=1)
                continue  # gauge outage
            doy = d.timetuple().tm_yday
            seasonal = 1.0 + 0.8 * math.sin(2 * math.pi * (doy - 30) / 365.25)
            val = max(0.5, scale * seasonal * (1 + rng.gauss(0, 0.08)))
            provisional = d > cutoff
            last_mod = self.loaded_at
            status = "Provisional" if provisional else "Approved"
            if provisional and self.revised_at:
                val *= 1.05
                status = "Approved"
                last_mod = self.revised_at
            recs.append({
                "type": "Feature",
                "id": f"{site}-{d.isoformat()}",
                "geometry": {"type": "Point", "coordinates": list(SITE_COORDS.get(site, (0, 0)))},
                "properties": {
                    "time_series_id": f"ts-{site}-00060-00003",
                    "monitoring_location_id": site,
                    "parameter_code": "00060",
                    "statistic_id": "00003",
                    "time": d.isoformat(),
                    "value": f"{val:.1f}",
                    "unit_of_measure": "ft^3/s",
                    "approval_status": status,
                    "qualifier": ["ESTIMATED"] if (i % 53 == 0) else None,
                    "last_modified": last_mod.isoformat().replace("+00:00", "Z"),
                },
            })
            d += timedelta(days=1)
        return recs

    # ---- http -----------------------------------------------------------------
    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if not request.url.path.endswith("/collections/daily/items"):
            return httpx.Response(404, json={"error": "not found"})
        q = {k: v[0] for k, v in parse_qs(urlparse(str(request.url)).query).items()}
        recs = self._records(q["monitoring_location_id"])
        if dt := q.get("datetime"):
            lo, _, hi = dt.partition("/")
            recs = [r for r in recs if (lo in ("", "..") or r["properties"]["time"] >= lo)
                    and (hi in ("", "..") or r["properties"]["time"] <= hi)]
        if lm := q.get("last_modified"):
            lo = _parse_ts(lm.partition("/")[0])
            recs = [r for r in recs if _parse_ts(r["properties"]["last_modified"]) >= lo]
        limit, offset = int(q.get("limit", 10_000)), int(q.get("offset", 0))
        page = recs[offset: offset + limit]
        links = [{"rel": "self", "href": str(request.url)}]
        if offset + limit < len(recs):
            nxt = dict(q, offset=str(offset + limit))
            base = str(request.url).split("?")[0]
            links.append({"rel": "next", "href": f"{base}?{urlencode(nxt)}"})
        return httpx.Response(200, json={
            "type": "FeatureCollection",
            "features": page,
            "numberReturned": len(page),
            "numberMatched": len(recs),
            "links": links,
        })

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handler)


def _parse_ts(s: str) -> datetime:
    return datetime.fromisoformat(s)
