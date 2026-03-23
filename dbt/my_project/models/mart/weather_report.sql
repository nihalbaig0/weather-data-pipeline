{{
    config(
        materialized='table'
    )
}}

select
    id,
    city,
    temperature,
    weather_descriptions as weather_description,
    wind_speed,
    weather_time_local,
    inserted_at_local
from {{ ref('stg_weather_data') }}
