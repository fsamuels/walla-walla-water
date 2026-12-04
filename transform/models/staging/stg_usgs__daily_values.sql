-- One row per time series per day: the most recently modified version USGS has sent.
-- Incremental pulls overlap, so the raw table holds exact re-deliveries; collapse those
-- first so `versions_received` counts real revisions (changed value/status/qualifier).
with distinct_versions as (
    select
        time_series_id, monitoring_location_id, parameter_code, statistic_id,
        observation_date, value, unit_of_measure, approval_status, qualifier,
        max(last_modified) as last_modified,
        max(_ingested_at)  as _ingested_at
    from {{ source('raw', 'usgs_daily_values') }}
    group by all
),
ranked as (
    select
        *,
        count(*) over (partition by time_series_id, observation_date) as versions_received,
        row_number() over (
            partition by time_series_id, observation_date
            order by last_modified desc, _ingested_at desc
        ) as rn
    from distinct_versions
)

select
    time_series_id,
    monitoring_location_id,
    parameter_code,
    statistic_id,
    observation_date,
    try_cast(value as double)                       as value,
    unit_of_measure,
    approval_status,
    approval_status = 'Provisional'                 as is_provisional,
    coalesce(qualifier ilike '%ESTIMATED%', false)  as is_estimated,
    qualifier,
    versions_received,
    versions_received > 1                           as was_revised,
    last_modified,
    _ingested_at                                    as ingested_at
from ranked
where rn = 1
