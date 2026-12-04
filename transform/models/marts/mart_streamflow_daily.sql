-- Analysis-ready daily streamflow with rolling stats, seasonal baseline, and anomaly flags.
with f as (
    select f.*, d.water_year, d.day_of_year, d.month_num, d.is_irrigation_season
    from {{ ref('fct_daily_streamflow') }} f
    join {{ ref('dim_date') }} d using (date_key)
),
rolling as (
    select
        *,
        avg(discharge_cfs) over w7  as discharge_7d_avg,
        avg(ln(greatest(discharge_cfs, 0.1))) over w30  as ln_30d_mean,
        stddev_samp(ln(greatest(discharge_cfs, 0.1))) over w30 as ln_30d_sd,
        count(*) over w30 as n_30d
    from f
    window
        w7  as (partition by monitoring_location_id order by observation_date
                range between interval 6 days preceding and current row),
        w30 as (partition by monitoring_location_id order by observation_date
                range between interval 30 days preceding and interval 1 day preceding)
),
baseline as (
    -- Median for this gauge on this day of year across all *other* water years.
    select a.monitoring_location_id, a.observation_date,
           median(b.discharge_cfs) as doy_median_cfs,
           count(distinct b.water_year) as baseline_years
    from f a
    join f b
      on a.monitoring_location_id = b.monitoring_location_id
     and abs(a.day_of_year - b.day_of_year) <= 3
     and a.water_year <> b.water_year
    group by 1, 2
)
select
    r.observation_date,
    r.date_key,
    r.monitoring_location_id,
    loc.name  as location_name,
    loc.river,
    r.water_year,
    r.month_num,
    r.is_irrigation_season,
    r.discharge_cfs,
    round(r.discharge_7d_avg, 1) as discharge_7d_avg,
    b.doy_median_cfs,
    b.baseline_years,
    case when b.doy_median_cfs > 0
         then round(100 * r.discharge_cfs / b.doy_median_cfs, 1) end as pct_of_median,
    case when r.ln_30d_sd > 0 and r.n_30d >= 20
         then round((ln(greatest(r.discharge_cfs, 0.1)) - r.ln_30d_mean) / r.ln_30d_sd, 2)
    end as z_score_30d,
    -- Needs 20+ trailing days so the first weeks of a record don't flag noise.
    coalesce(r.n_30d >= 20
             and abs((ln(greatest(r.discharge_cfs, 0.1)) - r.ln_30d_mean) / nullif(r.ln_30d_sd, 0)) > 3,
             false) as is_anomaly,
    r.approval_status,
    r.is_provisional,
    r.is_estimated,
    r.was_revised
from rolling r
left join baseline b using (monitoring_location_id, observation_date)
left join {{ ref('dim_monitoring_location') }} loc
  on loc.monitoring_location_id = r.monitoring_location_id and loc.is_current
