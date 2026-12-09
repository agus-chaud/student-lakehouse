set search_path to dbt_dev_marts;

\echo '1. Las 3 zonas con más ingresos de cada tipo'
with ranked as (
    select
        z.zone_type,
        f.zone_name,
        f.total_revenue_usd,
        row_number() over (
            partition by z.zone_type
            order by f.total_revenue_usd desc
        ) as position
    from fct_zone_performance as f
    inner join dim_zones as z on f.zone_name = z.zone_name
    where f.year = 2024
)

select zone_type, position, zone_name, round(total_revenue_usd::numeric) as revenue_usd
from ranked
where position <= 3
order by zone_type, position;

\echo '2. El día con más viajes'
select trip_date, day_of_week, total_trips, revenue_per_trip_usd
from fct_daily_summary
order by total_trips desc
limit 1;

\echo '3. Qué parte de los viajes y de los ingresos trae cada tipo de zona'
select
    z.zone_type,
    round(100.0 * sum(f.total_trips) / sum(sum(f.total_trips)) over (), 1) as pct_trips,
    round((100.0 * sum(f.total_revenue_usd) / sum(sum(f.total_revenue_usd)) over ())::numeric, 1) as pct_revenue
from fct_zone_performance as f
inner join dim_zones as z on f.zone_name = z.zone_name
where f.year = 2024
group by z.zone_type
order by pct_revenue desc;
