"""Dagster code location: `uv run dagster dev` then open http://localhost:3000.

Asset graph:
    raw/usgs_daily_values (Python extractor)
        -> dbt: stg_usgs__daily_values -> fct_daily_streamflow -> mart_streamflow_daily ...
"""

import os
from datetime import date, timedelta

import dagster as dg
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from ww_water.config import PROJECT_ROOT, get_settings
from ww_water.ingest import RAW_TABLE, connect, run_ingest
from ww_water.usgs import USGSClient

DBT_DIR = PROJECT_ROOT / "transform"
dbt_project = DbtProject(project_dir=DBT_DIR, profiles_dir=DBT_DIR)
dbt_project.prepare_if_dev()
if not dbt_project.manifest_path.exists():
    # Outside `dagster dev` (CLI runs, CI), build the manifest on first import.
    dbt_project.preparer.prepare(dbt_project)


def _client() -> USGSClient | None:
    """WW_FAKE_USGS=1 swaps in the synthetic fake server (CI / offline)."""
    if os.getenv("WW_FAKE_USGS") == "1":
        from ww_water.fake_usgs import FakeUSGS

        s = get_settings()
        return USGSClient(s.usgs_base_url, transport=FakeUSGS().transport())
    return None


@dg.asset(
    key=["raw", "usgs_daily_values"],
    group_name="ingestion",
    kinds={"python", "duckdb"},
    description="USGS daily mean discharge for Walla Walla basin gauges (append-only raw).",
)
def usgs_daily_values(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    results = run_ingest(get_settings(), _client())
    for r in results:
        context.log.info(f"{r.monitoring_location_id}: {r.mode} {r.window} -> {r.rows} rows")
    return dg.MaterializeResult(
        metadata={
            "rows_loaded": sum(r.rows for r in results),
            "pages": sum(r.pages for r in results),
            "by_site": dg.MetadataValue.json(
                {r.monitoring_location_id: {"mode": r.mode, "rows": r.rows} for r in results}
            ),
        }
    )


@dg.asset_check(asset=usgs_daily_values, description="Every gauge has a value within 5 days.")
def usgs_daily_values_fresh() -> dg.AssetCheckResult:
    s = get_settings()
    con = connect(s)
    rows = con.execute(
        f"select monitoring_location_id, max(observation_date) from {RAW_TABLE} group by 1"
    ).fetchall()
    con.close()
    latest = {site: d for site, d in rows}
    cutoff = date.today() - timedelta(days=5)
    stale = {site: str(latest.get(site)) for site in s.sites if not latest.get(site) or latest[site] < cutoff}
    return dg.AssetCheckResult(
        passed=not stale,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"stale_sites": dg.MetadataValue.json(stale)},
    )


@dbt_assets(manifest=dbt_project.manifest_path, project=dbt_project)
def ww_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


daily_job = dg.define_asset_job("daily_refresh", selection=dg.AssetSelection.all())

daily_schedule = dg.ScheduleDefinition(
    job=daily_job,
    cron_schedule="17 7 * * *",  # USGS daily values settle overnight
    execution_timezone="America/Los_Angeles",
    default_status=dg.DefaultScheduleStatus.STOPPED,
)

defs = dg.Definitions(
    assets=[usgs_daily_values, ww_dbt_assets],
    asset_checks=[usgs_daily_values_fresh],
    jobs=[daily_job],
    schedules=[daily_schedule],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
