select * from {{ ref('fct_daily_streamflow') }} where discharge_cfs < 0
