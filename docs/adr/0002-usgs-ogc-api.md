# ADR 0002: Ingest from the USGS OGC API with a last_modified watermark

- Status: Accepted
- Date: 2026-12-03

## Context

USGS daily values come from two API families:

- Legacy WaterServices (`waterservices.usgs.gov/nwis/dv`). USGS has announced it will
  be decommissioned in Q1 2027.
- The modern Water Data OGC API (`api.waterdata.usgs.gov/ogcapi/v0`), collection
  `daily`. Records carry `approval_status` (Provisional/Approved) and `last_modified`,
  and both `time` and `last_modified` can be filtered with intervals.

Recent values are provisional and are revised, sometimes months later, when approved.

## Decision

1. Use the OGC API only.
2. Empty warehouse: backfill by observation date (`datetime=<start>/..`).
3. After that: query by `last_modified=<watermark - 1 day>/..`, where the watermark is
   the max `last_modified` already loaded for that site, parameter, and statistic.
4. Append every row to `raw.usgs_daily_values` and land each page as JSON. Dedupe in
   dbt staging (latest `last_modified` wins; identical re-deliveries collapse).
5. `fct_daily_streamflow` is incremental with `delete+insert` on
   (monitoring_location_id, observation_date), filtered on `last_modified`, so revised
   days overwrite their provisional versions.

## Consequences

- One request per site per day captures both new days and revisions.
- The raw table grows with every revision. That is acceptable at this scale and is what
  makes revision history visible (`was_revised`, `versions_received`).
- The 1-day overlap re-reads some rows each run. Staging handles this by design.
- If USGS ever bulk-refreshes `last_modified` without changing values, one run will
  re-pull a lot of history. Staging still dedupes it correctly; only runtime suffers.
- Pagination follows the OGC `links[rel=next]` contract rather than computing offsets,
  so the client does not depend on server paging details.
