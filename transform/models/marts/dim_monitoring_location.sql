-- Full SCD2 history of gauge metadata. Join facts on is_current for "as of now" names,
-- or on the validity window for "as of the observation date".
select
    md5(monitoring_location_id || '|' || cast(dbt_valid_from as varchar)) as monitoring_location_sk,
    monitoring_location_id,
    name,
    river,
    role,
    is_active,
    dbt_valid_from                    as valid_from,
    dbt_valid_to                      as valid_to,
    dbt_valid_to is null              as is_current
from {{ ref('monitoring_locations_snapshot') }}
