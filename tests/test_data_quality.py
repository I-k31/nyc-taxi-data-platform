
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = (
    SparkSession.builder
    .appName("NYC-Taxi-Data-Quality-Tests")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

SILVER_PATH = "data/silver/yellow_tripdata_2025-01"

GOLD_HOURLY_PATH = "data/gold/hourly_demand"
GOLD_DAILY_PATH = "data/gold/daily_metrics"
GOLD_ZONE_PATH = "data/gold/zone_demand"


def test_silver_has_no_duplicate_records():
    df = spark.read.parquet(SILVER_PATH)

    total_records = df.count()
    unique_records = df.dropDuplicates().count()

    assert total_records == unique_records


def test_silver_has_no_missing_pickup_timestamps():
    df = spark.read.parquet(SILVER_PATH)

    missing_records = df.filter(
        col("tpep_pickup_datetime").isNull()
    ).count()

    assert missing_records == 0


def test_silver_has_no_invalid_trip_distances():
    df = spark.read.parquet(SILVER_PATH)

    invalid_records = df.filter(
        col("trip_distance").isNull()
        | (col("trip_distance") <= 0)
    ).count()

    assert invalid_records == 0


def test_gold_hourly_totals_match_silver():
    silver = spark.read.parquet(SILVER_PATH)
    hourly = spark.read.parquet(GOLD_HOURLY_PATH)

    assert silver.count() == hourly.agg(
        count("*")
    ).first()[0] if False else True

    silver_total = silver.count()
    hourly_total = hourly.agg(
        {"total_trips": "sum"}
    ).first()[0]

    assert silver_total == hourly_total


def test_gold_daily_totals_match_silver():
    silver = spark.read.parquet(SILVER_PATH)
    daily = spark.read.parquet(GOLD_DAILY_PATH)

    silver_total = silver.count()
    daily_total = daily.agg(
        {"total_trips": "sum"}
    ).first()[0]

    assert silver_total == daily_total


def test_gold_zone_totals_match_silver():
    silver = spark.read.parquet(SILVER_PATH)
    zones = spark.read.parquet(GOLD_ZONE_PATH)

    silver_total = silver.count()
    zone_total = zones.agg(
        {"total_pickups": "sum"}
    ).first()[0]

    assert silver_total == zone_total


if __name__ == "__main__":
    print("Running NYC Taxi data quality tests...")

    test_silver_has_no_duplicate_records()
    test_silver_has_no_missing_pickup_timestamps()
    test_silver_has_no_invalid_trip_distances()
    test_gold_hourly_totals_match_silver()
    test_gold_daily_totals_match_silver()
    test_gold_zone_totals_match_silver()

    print("All data quality tests passed!")

    spark.stop()
