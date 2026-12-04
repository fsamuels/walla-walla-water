{{ config(
    materialized='incremental',
    unique_key=['monitoring_location_id', 'observation_date'],
    incremental_strategy='delete+insert'
) }}

-- Daily mean discharge (cfs). Incremental on last_modified so approved revisions of old
-- days replace their provisional versions instead of being skipped.
select
    cast(strftime(observation_date, '%Y%m%d') as integer) as date_key,
    observation_date,
    monitoring_location_id,
    value                as discharge_cfs,
    approval_status,
    is_provisional,
    is_estimated,
    was_revised,
    versions_received,
    last_modified
from {{ ref('stg_usgs__daily_values') }}
where parameter_code = '00060'
  and statistic_id = '00003'
{% if is_incremental() %}
  and last_modified >= (select max(last_modified) - interval 1 day from {{ this }})
{% endif %}
