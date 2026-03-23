{{
    config(
        materialized='table'
    )
}}

select
    city,
    (weather_time_local::date) as date,
    round(avg(temperature)::numeric, 2) as avg_temperature,
    round(avg(wind_speed)::numeric, 2) as avg_wind_speed
from {{ ref('stg_weather_data') }}
group by
    city,
    weather_time_local::date
order by
    city,
    weather_time_local::date
