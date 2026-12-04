# Walla Walla Valley water pipeline

A small, production-shaped data pipeline for daily streamflow in the Walla Walla
River basin (SE Washington). Python ingests USGS data, dbt models it in DuckDB,
Dagster schedules and monitors it, and Streamlit serves a dashboard.

Built as a hands-on data engineering portfolio project. NOAA weather and WSU
AgWeatherNet sources are next.

```mermaid
flowchart LR
    USGS[USGS Water Data<br/>OGC API: daily] -->|httpx, paginated,<br/>incremental on last_modified| RAWF[(data/raw/*.json<br/>landed pages)]
    USGS --> RAW[(DuckDB raw.usgs_daily_values<br/>append-only)]
    SEED[seeds/monitoring_locations.csv] --> SNAP[snapshot: SCD2 gauges]
    RAW --> STG[stg_usgs__daily_values<br/>dedupe to latest version]
    STG --> FCT[fct_daily_streamflow<br/>incremental]
    STG --> DATE[dim_date]
    SNAP --> DLOC[dim_monitoring_location]
    FCT --> MART[mart_streamflow_daily<br/>7d avg, baseline, anomalies]
    DATE --> MART
    DLOC --> MART
    FCT --> GAPS[mart_streamflow_gaps]
    MART --> DASH[Streamlit dashboard]
    GAPS --> DASH
    subgraph Dagster [Dagster: daily schedule, asset checks, lineage]
      RAW
      STG
      FCT
      MART
      GAPS
    end
```

## Gauges

| USGS id | Name | Why |
|---|---|---|
| USGS-14017000 | Touchet River at Bolles, WA | Main Touchet River gauge |
| USGS-14018500 | Walla Walla River near Touchet, WA | Basin outlet, below the Touchet confluence |
| USGS-14013000 | Mill Creek near Walla Walla, WA | Upper-basin tributary, long record |

Change the list with `WW_SITES` and keep `transform/seeds/monitoring_locations.csv` in sync.

## Quick start

Requires [uv](https://docs.astral.sh/uv/).

```bash
make setup        # install
make run          # ingest real USGS data (backfills from WY2016 on first run) + dbt build
make dashboard    # http://localhost:8501
make dagster      # http://localhost:3000  (asset graph, runs, checks, schedule)
make docs         # dbt docs and lineage graph
```

No network? `make demo` runs the whole pipeline on a built-in fake USGS server.
**Demo data is synthetic** (a made-up seasonal curve with noise) and is used only for
tests, CI, and the screenshot below.

![Dashboard on synthetic demo data](docs/img/dashboard-synthetic.png)
*Screenshot uses synthetic demo data, not real streamflow.*

## Design decisions

- **Modern USGS API.** Legacy `waterservices.usgs.gov` is scheduled for decommission
  in Q1 2027, so ingestion targets the OGC API from day one. See
  [ADR 0002](docs/adr/0002-usgs-ogc-api.md).
- **Append-only raw, dedupe in dbt.** USGS publishes *provisional* values and revises
  them on approval. The raw table keeps every version; staging picks the latest. This
  keeps reprocessing possible and lets the dashboard show how much data was revised.
- **Incremental on `last_modified`, not observation date.** A date-based watermark
  misses revisions to old days. Querying by refresh time picks up new days and
  revised days in one request, with a 1-day overlap for safety. Exact re-deliveries
  from the overlap are collapsed in staging.
- **Raw pages landed as JSON** under `data/raw/` for audit and replay.
- **SCD2 on gauge metadata** with a dbt snapshot, so renamed or retired gauges keep history.
- **Data quality** in two places: dbt tests (uniqueness, accepted values,
  relationships, non-negative flow, warn-level recent gaps) and a Dagster freshness
  check on the raw asset.
- **DuckDB, local-first.** Zero cost and zero ops for a single-node dataset this size.
  The dbt models are portable to BigQuery or Snowflake. See
  [ADR 0001](docs/adr/0001-local-first-stack.md).

## Layout

```
src/ww_water/      usgs.py (API client), ingest.py (raw load), definitions.py (Dagster),
                   fake_usgs.py (synthetic test server), cli.py
transform/         dbt project: staging, marts, snapshot, seeds, tests
dashboard/app.py   Streamlit
tests/             unit tests + end-to-end test of the revision flow through dbt
docs/adr/          architecture decision records
```

## Tests

`make test` runs unit tests and an end-to-end test: ingest → dbt build → USGS
"approves" provisional data with new values → incremental ingest and dbt build →
assert the fact table has no provisional rows, no duplicates, and the revisions
counted correctly. CI runs the same on every push.

## Roadmap

- [ ] NOAA daily precipitation/temperature (GHCN-D) for Walla Walla area stations
- [ ] WSU AgWeatherNet (evapotranspiration, soil temp)
- [ ] Pull gauge metadata from the `monitoring-locations` endpoint instead of a seed
- [ ] Partition the raw asset by site in Dagster for targeted backfills
- [ ] Optional: deploy to BigQuery + MotherDuck or Dagster+ Serverless

## Data source

U.S. Geological Survey, Water Data for the Nation, https://waterdata.usgs.gov.
Provisional data are subject to revision.
