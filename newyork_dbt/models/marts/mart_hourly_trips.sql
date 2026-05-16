{{ config(materialized='table') }}

SELECT
    pickup_hour,

    COUNT(*) AS total_trips,

    AVG(trip_duration_minutes) AS avg_trip_duration,

    AVG(trip_speed_mph) AS avg_speed

FROM {{ ref('fact_trips') }}

GROUP BY pickup_hour

ORDER BY pickup_hour