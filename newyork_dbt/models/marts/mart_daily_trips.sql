{{ config(materialized='table') }}

SELECT
    pickup_date,

    COUNT(*) AS total_trips,

    AVG(fare_amount) AS avg_fare,

    AVG(trip_distance) AS avg_distance,

    AVG(tip_percentage) AS avg_tip_percentage,

    SUM(total_amount) AS total_revenue

FROM {{ ref('fact_trips') }}

GROUP BY pickup_date