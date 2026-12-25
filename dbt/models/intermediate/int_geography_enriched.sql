-- Flattens the 3NF geography hierarchy (address -> stateprovince -> countryregion + salesterritory)
-- for Metabase map visualizations and geographic drill-downs (BQ6).
with addresses as (
    select * from {{ ref('stg_aw__addresses') }}
),

states as (
    select * from {{ ref('stg_aw__state_provinces') }}
),

countries as (
    select * from {{ ref('stg_aw__country_regions') }}
),

territories as (
    select * from {{ ref('stg_aw__sales_territories') }}
)

select
    a.address_id,
    a.city,
    a.postal_code,
    s.state_province_id,
    coalesce(s.state_province_code, 'N/A')          as state_province_code,
    coalesce(s.state_province_name, 'Unknown')      as state_province_name,
    coalesce(s.country_region_code, 'N/A')          as country_region_code,
    coalesce(c.country_region_name, 'Unknown')      as country_region_name,
    s.territory_id,
    coalesce(t.territory_name, 'Unknown')           as territory_name,
    coalesce(t.territory_group, 'Unknown')          as territory_group
from addresses a
left join states s
    on a.state_province_id = s.state_province_id
left join countries c
    on s.country_region_code = c.country_region_code
left join territories t
    on s.territory_id = t.territory_id
