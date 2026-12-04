{{ config(severity='warn') }}
-- Missing days in the last 14 days of each gauge's record usually mean an outage worth a look.
select g.*
from {{ ref('mart_streamflow_gaps') }} g
join (select monitoring_location_id, max(observation_date) hi
      from {{ ref('fct_daily_streamflow') }} group by 1) m using (monitoring_location_id)
where g.observation_date > m.hi - interval 14 days
