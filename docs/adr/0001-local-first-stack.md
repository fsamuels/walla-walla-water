# ADR 0001: Local-first stack (DuckDB + dbt + Dagster)

- Status: Accepted
- Date: 2026-12-03

## Context

The project needs to show production data-engineering practice (ingestion, modeling,
orchestration, testing, CI) on a dataset that is small: a few gauges × ~365 rows per
year. It should cost nothing to run, work offline, and be easy for a reviewer to clone
and run in minutes.

## Options considered

| Option | Pros | Cons |
|---|---|---|
| DuckDB + dbt + Dagster (local) | Free, one-command setup, same dbt patterns as cloud warehouses, Dagster has first-class dbt integration and asset lineage | Single-node; no shared warehouse |
| BigQuery/Snowflake + dbt + Airflow | Mirrors many job descriptions | Accounts, credentials, and cost for reviewers; Airflow is heavy to run locally |
| Pandas scripts + cron | Simplest | Shows none of the modeling, testing, or lineage skills the project exists to show |

## Decision

DuckDB as the warehouse, dbt-duckdb for transformations, Dagster for orchestration,
Streamlit for the dashboard, uv for packaging.

## Consequences

- Anyone can run `make demo` with no credentials.
- dbt SQL uses DuckDB dialect in a few places (`generate_series`, `group by all`,
  `median`). Porting to BigQuery/Snowflake means adjusting those, not redesigning.
- Concurrency is limited: the dashboard opens DuckDB read-only and must not run while
  dbt holds the write lock. Fine locally; revisit (MotherDuck or a cloud warehouse) if
  this is ever hosted.
