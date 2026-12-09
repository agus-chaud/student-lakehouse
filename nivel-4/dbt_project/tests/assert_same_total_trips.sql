-- Falla si los dos marts no suman la misma cantidad de viajes.
with zones as (
    select sum(total_trips) as trips from {{ ref('fct_zone_performance') }}
),

days as (
    select sum(total_trips) as trips from {{ ref('fct_daily_summary') }}
)

select
    zones.trips as trips_by_zone,
    days.trips as trips_by_day
from zones
cross join days
where zones.trips is distinct from days.trips
