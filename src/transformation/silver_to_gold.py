from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, to_date, hour, avg, round
)

spark = (
    SparkSession.builder
    .appName("NYC-Taxi-Silver-to-Gold")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

input_path = "data/silver/yellow_tripdata_2025-01"

df = spark.read.parquet(input_path)


# 1. HOURLY TAXI DEMAND

hourly_demand = (
    df
    .withColumn("pickup_date", to_date("tpep_pickup_datetime"))
    .withColumn("pickup_hour", hour("tpep_pickup_datetime"))
    .groupBy("pickup_date", "pickup_hour")
    .agg(count("*").alias("total_trips"))
    .orderBy("pickup_date", "pickup_hour")
)

hourly_demand.write.mode("overwrite").parquet(
    "data/gold/hourly_demand"
)

print("Hourly demand aggregation completed!")


# 2. TAXI DEMAND BY PICKUP ZONE

zone_demand = (
    df
    .groupBy("PULocationID")
    .agg(count("*").alias("total_pickups"))
    .orderBy(col("total_pickups").desc())
)

zone_demand.write.mode("overwrite").parquet(
    "data/gold/zone_demand"
)

print("Zone demand aggregation completed!")


# 3. DAILY TAXI METRICS

daily_metrics = (
    df
    .withColumn("pickup_date", to_date("tpep_pickup_datetime"))
    .groupBy("pickup_date")
    .agg(
        count("*").alias("total_trips"),
        round(avg("trip_distance"), 2).alias("avg_trip_distance"),
        round(avg("fare_amount"), 2).alias("avg_fare"),
        round(avg("trip_duration_minutes"), 2).alias("avg_trip_duration")
    )
    .orderBy("pickup_date")
)

daily_metrics.write.mode("overwrite").parquet(
    "data/gold/daily_metrics"
)

print("Daily metrics aggregation completed!")
daily_metrics.show(10)


spark.stop()

print("All Gold transformations completed!")
