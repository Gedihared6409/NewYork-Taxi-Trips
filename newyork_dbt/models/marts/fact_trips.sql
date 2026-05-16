{{ config(materialized='table') }}

SELECT
    vendor_id,

    pickup_location_id,
    dropoff_location_id,

    pickup_date,
    pickup_hour,
    pickup_day_name,

    passenger_count,

    trip_distance,
    trip_duration_minutes,
    trip_speed_mph,

    fare_amount,
    tip_amount,
    total_amount,
    tip_percentage

FROM {{ ref('stg_taxi_trips') }}