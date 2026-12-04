-- Calendar spanning the observed data. Water years run Oct 1 - Sep 30 and are named
-- for the calendar year they end in. Irrigation season in the valley is roughly Apr-Oct.
with bounds as (
    select min(observation_date) as lo, max(observation_date) as hi
    from {{ ref('stg_usgs__daily_values') }}
),
spine as (
    select cast(d as date) as date_day
    from bounds, generate_series(bounds.lo, bounds.hi, interval 1 day) as t(d)
)
select
    date_day,
    cast(strftime(date_day, '%Y%m%d') as integer)                   as date_key,
    year(date_day)                                                  as calendar_year,
    month(date_day)                                                 as month_num,
    strftime(date_day, '%b')                                        as month_name,
    dayofyear(date_day)                                             as day_of_year,
    case when month(date_day) >= 10 then year(date_day) + 1 else year(date_day) end
                                                                    as water_year,
    month(date_day) between 4 and 10                                as is_irrigation_season
from spine
