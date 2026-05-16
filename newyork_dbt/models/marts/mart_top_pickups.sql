{{ config(materialized='table') }}

SELECT
    pickup_location_id,

    COUNT(*) AS total_pickups,

    AVG(total_amount) AS avg_trip_value

FROM {{ ref('fact_trips') }}

GROUP BY pickup_location_id

ORDER BY total_pickups DESC