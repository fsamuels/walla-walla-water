-- Days with no daily value between each gauge's first and last observation.
with bounds as (
    select monitoring_location_id, min(observation_date) lo, max(observation_date) hi
    from {{ ref('fct_daily_streamflow') }}
    group by 1
),
expected as (
    select b.monitoring_location_id, d.date_day as observation_date
    from bounds b
    join {{ ref('dim_date') }} d on d.date_day between b.lo and b.hi
)
select e.monitoring_location_id, e.observation_date
from expected e
left join {{ ref('fct_daily_streamflow') }} f using (monitoring_location_id, observation_date)
where f.observation_date is null
