
{{ config(materialized='table') }}

SELECT
    CAST(pickup_datetime AS DATE) AS pickup_date,
    EXTRACT(HOUR FROM pickup_datetime) AS pickup_hour,

    COUNT(*) AS total_trips,
    COUNT(DISTINCT pickup_location_id) AS unique_pickup_zones,

    ROUND(AVG(trip_distance), 2) AS avg_trip_distance,
    ROUND(AVG(trip_duration_minutes), 2) AS avg_trip_duration_minutes,
    ROUND(SUM(fare_amount), 2) AS total_fare_revenue

FROM {{ ref('stg_taxi_trips') }}

GROUP BY
    CAST(pickup_datetime AS DATE),
    EXTRACT(HOUR FROM pickup_datetime)
