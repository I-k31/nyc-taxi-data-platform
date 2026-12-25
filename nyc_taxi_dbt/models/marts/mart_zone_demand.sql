{{ config(materialized='table') }}

SELECT
    pickup_location_id,
    COUNT(*) AS total_trips,
    ROUND(AVG(trip_distance), 2) AS avg_trip_distance,
    ROUND(AVG(trip_duration_minutes), 2) AS avg_trip_duration_minutes,
    ROUND(SUM(fare_amount), 2) AS total_fare_revenue

FROM {{ ref('stg_taxi_trips') }}

GROUP BY
    pickup_location_id
