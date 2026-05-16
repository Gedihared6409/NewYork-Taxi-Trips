SELECT
    -- timestamps
    tpep_pickup_datetime,
    tpep_dropoff_datetime,

    -- passenger info
    passenger_count,

    -- trip info
    trip_distance,
    fare_amount,
    tip_amount,
    total_amount,
    "VendorID" AS vendor_id,
    "PULocationID" AS pickup_location_id,
    "DOLocationID" AS dropoff_location_id,

  
    EXTRACT(EPOCH FROM (
        tpep_dropoff_datetime - tpep_pickup_datetime
    )) / 60 AS trip_duration_minutes,

    -- pickup date
    DATE(tpep_pickup_datetime) AS pickup_date,

    -- pickup hour
    EXTRACT(HOUR FROM tpep_pickup_datetime) AS pickup_hour,

    -- day name
    TO_CHAR(tpep_pickup_datetime, 'Day') AS pickup_day_name,

    -- tip percentage
    (tip_amount / NULLIF(fare_amount, 0)) * 100 AS tip_percentage,

    -- trip speed
    trip_distance / NULLIF(
        EXTRACT(EPOCH FROM (
            tpep_dropoff_datetime - tpep_pickup_datetime
        )) / 3600,
        0
    ) AS trip_speed_mph

FROM public.nyc_taxi_raw3

WHERE
    trip_distance > 0
    AND fare_amount > 0
    AND tpep_dropoff_datetime > tpep_pickup_datetime