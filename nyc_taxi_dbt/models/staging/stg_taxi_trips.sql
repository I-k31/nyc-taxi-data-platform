{{ config(materialized='view') }}

SELECT
    VendorID AS vendor_id,
    tpep_pickup_datetime AS pickup_datetime,
    tpep_dropoff_datetime AS dropoff_datetime,
    passenger_count,
    trip_distance,
    RatecodeID AS rate_code_id,
    store_and_fwd_flag,
    PULocationID AS pickup_location_id,
    DOLocationID AS dropoff_location_id,
    payment_type,
    fare_amount,
    tip_amount,
    tolls_amount,
    total_amount,
    trip_duration_minutes
FROM read_parquet(
    '{{ env_var("NYC_TAXI_SILVER_PATH") }}',
    union_by_name = true
)
WHERE
    trip_distance > 0
    AND trip_duration_minutes > 0
