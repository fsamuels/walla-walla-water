"""Extract USGS daily values and load them into the raw layer.

Design:
- Every API page is landed unchanged as JSON under data/raw/ (replayable, auditable).
- Rows are appended to raw.usgs_daily_values in DuckDB. The raw table is append-only;
  dbt picks the latest version of each observation. USGS revises provisional values
  when they are approved, so the same (time_series_id, time) can arrive several times.
- Incremental runs ask the API for records whose `last_modified` is newer than the
  warehouse's watermark (minus an overlap), which captures both new days and revisions
  to old days in one query.
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from ww_water.config import PARAM_DISCHARGE_CFS, STAT_DAILY_MEAN, Settings
from ww_water.usgs import DailyQuery, USGSClient

log = logging.getLogger(__name__)

RAW_TABLE = "raw.usgs_daily_values"
WATERMARK_OVERLAP = timedelta(days=1)

DDL = f"""
create schema if not exists raw;
create table if not exists {RAW_TABLE} (
    feature_id              varchar,
    time_series_id          varchar,
    monitoring_location_id  varchar,
    parameter_code          varchar,
    statistic_id            varchar,
    observation_date        date,
    value                   varchar,
    unit_of_measure         varchar,
    approval_status         varchar,
    qualifier               varchar,
    last_modified           timestamptz,
    geometry                json,
    _run_id                 varchar,
    _source_file            varchar,
    _ingested_at            timestamptz
);
"""

COLUMNS = (
    "feature_id", "time_series_id", "monitoring_location_id", "parameter_code",
    "statistic_id", "observation_date", "value", "unit_of_measure", "approval_status",
    "qualifier", "last_modified", "geometry", "_run_id", "_source_file", "_ingested_at",
)


@dataclass
class SiteResult:
    monitoring_location_id: str
    mode: str  # "backfill" or "incremental"
    window: str
    pages: int
    rows: int


def connect(settings: Settings) -> duckdb.DuckDBPyConnection:
    settings.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(settings.duckdb_path))
    con.execute(DDL)
    return con


def get_watermark(
    con: duckdb.DuckDBPyConnection, site: str, parameter_code: str, statistic_id: str
) -> datetime | None:
    row = con.execute(
        f"""select max(last_modified) from {RAW_TABLE}
            where monitoring_location_id = ? and parameter_code = ? and statistic_id = ?""",
        [site, parameter_code, statistic_id],
    ).fetchone()
    return row[0] if row and row[0] else None


def build_query(
    site: str,
    watermark: datetime | None,
    backfill_start: str,
    parameter_code: str = PARAM_DISCHARGE_CFS,
    statistic_id: str = STAT_DAILY_MEAN,
) -> tuple[str, DailyQuery]:
    if watermark is None:
        return "backfill", DailyQuery(site, parameter_code, statistic_id,
                                      datetime=f"{backfill_start}/..")
    since = (watermark - WATERMARK_OVERLAP).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    return "incremental", DailyQuery(site, parameter_code, statistic_id,
                                     last_modified=f"{since}/..")


def _qualifier(v: Any) -> str | None:
    if v is None or v == "" or v == []:
        return None
    return json.dumps(v) if isinstance(v, (list, dict)) else str(v)


def features_to_rows(
    page: dict[str, Any], run_id: str, source_file: str, ingested_at: datetime
) -> list[tuple]:
    rows = []
    for feat in page.get("features", []):
        p = feat.get("properties", {})
        rows.append((
            str(feat.get("id")) if feat.get("id") is not None else None,
            p.get("time_series_id"),
            p.get("monitoring_location_id"),
            p.get("parameter_code"),
            p.get("statistic_id"),
            p.get("time"),
            None if p.get("value") is None else str(p.get("value")),
            p.get("unit_of_measure"),
            p.get("approval_status"),
            _qualifier(p.get("qualifier")),
            p.get("last_modified"),
            json.dumps(feat.get("geometry")) if feat.get("geometry") else None,
            run_id,
            source_file,
            ingested_at,
        ))
    return rows


def land_page(raw_dir: Path, site: str, run_id: str, page_no: int, page: dict) -> Path:
    day = datetime.now(UTC).strftime("%Y-%m-%d")
    out = raw_dir / "usgs" / "daily" / f"site={site}" / f"ingest_date={day}"
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{run_id}_page{page_no:04d}.json"
    path.write_text(json.dumps(page))
    return path


def insert_rows(con: duckdb.DuckDBPyConnection, rows: Iterable[tuple]) -> int:
    rows = list(rows)
    if rows:
        placeholders = ", ".join("?" for _ in COLUMNS)
        con.executemany(
            f"insert into {RAW_TABLE} ({', '.join(COLUMNS)}) values ({placeholders})", rows
        )
    return len(rows)


def ingest_site(
    con: duckdb.DuckDBPyConnection,
    client: USGSClient,
    settings: Settings,
    site: str,
    run_id: str,
) -> SiteResult:
    watermark = get_watermark(con, site, PARAM_DISCHARGE_CFS, STAT_DAILY_MEAN)
    mode, query = build_query(site, watermark, settings.backfill_start)
    window = query.datetime or query.last_modified or ""
    log.info("%s: %s window=%s", site, mode, window)

    pages = rows = 0
    ingested_at = datetime.now(UTC)
    con.execute("begin")
    try:
        for page in client.iter_daily_pages(query):
            pages += 1
            path = land_page(settings.raw_dir, site, run_id, pages, page)
            rows += insert_rows(con, features_to_rows(page, run_id, str(path), ingested_at))
        con.execute("commit")
    except Exception:
        con.execute("rollback")
        raise
    return SiteResult(site, mode, window, pages, rows)


def run_ingest(settings: Settings, client: USGSClient | None = None) -> list[SiteResult]:
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid.uuid4().hex[:6]
    own_client = client is None
    client = client or USGSClient(settings.usgs_base_url, settings.usgs_api_key)
    con = connect(settings)
    try:
        return [ingest_site(con, client, settings, s, run_id) for s in settings.sites]
    finally:
        con.close()
        if own_client:
            client.close()
