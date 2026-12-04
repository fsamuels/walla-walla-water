"""End to end: fake USGS -> raw -> dbt build -> USGS approves data -> incremental dbt build."""

import os
from datetime import UTC, datetime

import duckdb
import pytest
from dbt.cli.main import dbtRunner

from ww_water.config import PROJECT_ROOT, Settings
from ww_water.fake_usgs import FakeUSGS
from ww_water.ingest import run_ingest
from ww_water.usgs import USGSClient

DBT_DIR = PROJECT_ROOT / "transform"


def dbt_build(db_path):
    os.environ["WW_DUCKDB_PATH"] = str(db_path)
    res = dbtRunner().invoke(
        ["build", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR), "--quiet",
         "--target-path", str(db_path.parent / "dbt_target")]
    )
    assert res.success, res.exception


@pytest.mark.filterwarnings("ignore")
def test_revisions_flow_through_incremental_fact(tmp_path, monkeypatch):
    db = tmp_path / "warehouse.duckdb"
    monkeypatch.setenv("WW_DUCKDB_PATH", str(db))
    settings = Settings(data_dir=tmp_path, sites=("USGS-14017000",), backfill_start="2025-10-01")
    fake = FakeUSGS()

    def client():
        return USGSClient(settings.usgs_base_url, transport=fake.transport(), backoff_seconds=0)

    run_ingest(settings, client())
    dbt_build(db)

    q = """select count(*) filter (where is_provisional), count(*) filter (where was_revised)
           from marts.fct_daily_streamflow"""
    with duckdb.connect(str(db)) as con:
        provisional_before, revised_before = con.execute(q).fetchone()
    assert provisional_before > 0 and revised_before == 0

    fake.approve_provisional(datetime(2026, 2, 1, tzinfo=UTC))
    run_ingest(settings, client())
    dbt_build(db)

    with duckdb.connect(str(db)) as con:
        provisional_after, revised_after = con.execute(q).fetchone()
        dupes = con.execute("""select count(*) from (select monitoring_location_id, observation_date
                               from marts.fct_daily_streamflow group by 1, 2 having count(*) > 1)""").fetchone()[0]
    assert provisional_after == 0
    assert revised_after == provisional_before
    assert dupes == 0
