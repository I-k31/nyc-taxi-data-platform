
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, unix_timestamp

# 1. Start Spark
spark = (
    SparkSession.builder
    .appName("NYC-Taxi-Bronze-to-Silver")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

# 2. Define file locations
input_path = "data/bronze/yellow_tripdata_2025-01.parquet"
output_path = "data/silver/yellow_tripdata_2025-01"

# 3. Read Bronze data
df = spark.read.parquet(input_path)

print("Bronze record count:", df.count())

# 4. Remove duplicate records
df = df.dropDuplicates()

# 5. Remove invalid timestamps
df = df.filter(
    col("tpep_pickup_datetime").isNotNull()
    & col("tpep_dropoff_datetime").isNotNull()
)

# 6. Calculate trip duration in minutes
df = df.withColumn(
    "trip_duration_minutes",
    (
        unix_timestamp("tpep_dropoff_datetime")
        - unix_timestamp("tpep_pickup_datetime")
    ) / 60
)

# 7. Apply basic validation rules
df = df.filter(
    (col("trip_duration_minutes") > 0)
    & (col("trip_distance") > 0)
    & (col("fare_amount") >= 0)
)

# 8. Save Silver data
df.write.mode("overwrite").parquet(output_path)

print("Silver record count:", df.count())
print("Silver transformation completed!")

spark.stop()
