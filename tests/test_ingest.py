from datetime import UTC, datetime

import httpx
import pytest

from ww_water.config import Settings
from ww_water.fake_usgs import FakeUSGS
from ww_water.ingest import RAW_TABLE, connect, run_ingest
from ww_water.usgs import DailyQuery, USGSClient

SITES = ("USGS-14017000", "USGS-14018500")


@pytest.fixture
def settings(tmp_path):
    return Settings(data_dir=tmp_path, backfill_start="2025-10-01", sites=SITES)


def client_for(fake: FakeUSGS, settings: Settings) -> USGSClient:
    return USGSClient(settings.usgs_base_url, transport=fake.transport(), backoff_seconds=0)


def test_pagination_follows_next_links(settings):
    fake = FakeUSGS()
    with client_for(fake, settings) as c:
        pages = list(c.iter_daily_pages(
            DailyQuery("USGS-14017000", "00060", "00003", datetime="2025-10-01/..", limit=25)
        ))
    total = sum(len(p["features"]) for p in pages)
    assert len(pages) > 1
    assert total == pages[0]["numberMatched"]


def test_backfill_then_incremental_captures_revisions(settings):
    fake = FakeUSGS()
    first = run_ingest(settings, client_for(fake, settings))
    assert {r.mode for r in first} == {"backfill"}
    assert all(r.rows > 0 for r in first)

    # Nothing changed upstream: incremental re-reads only the overlap window.
    second = run_ingest(settings, client_for(fake, settings))
    assert {r.mode for r in second} == {"incremental"}

    # USGS approves the provisional tail with revised values.
    fake.approve_provisional(datetime(2026, 2, 1, tzinfo=UTC))
    third = run_ingest(settings, client_for(fake, settings))
    assert all(r.rows > 0 for r in third)
    assert "last_modified" in str(fake.requests[-1].url)

    con = connect(settings)
    dupes = con.execute(f"""
        select count(*) from (
          select time_series_id, observation_date from {RAW_TABLE}
          group by 1, 2 having count(distinct approval_status) > 1)
    """).fetchone()[0]
    con.close()
    assert dupes > 0, "raw layer should keep both provisional and approved versions"


def test_retries_on_503(settings):
    calls = {"n": 0}
    fake = FakeUSGS()

    def flaky(request):
        calls["n"] += 1
        if calls["n"] < 3:
            return httpx.Response(503)
        return fake.handler(request)

    c = USGSClient(settings.usgs_base_url, transport=httpx.MockTransport(flaky),
                   backoff_seconds=0)
    pages = list(c.iter_daily_pages(DailyQuery("USGS-14017000", "00060", "00003",
                                               datetime="2025-10-01/..")))
    assert calls["n"] == 3 and pages[0]["features"]


def test_api_key_header_sent(settings):
    seen = {}

    def handler(request):
        seen["key"] = request.headers.get("X-Api-Key")
        return httpx.Response(200, json={"features": [], "links": []})

    c = USGSClient(settings.usgs_base_url, api_key="abc", transport=httpx.MockTransport(handler))
    list(c.iter_daily_pages(DailyQuery("USGS-1", "00060", "00003")))
    assert seen["key"] == "abc"
