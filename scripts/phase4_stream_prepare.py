"""
Phase 4 (Structured Streaming) - step 1: prepare the replay files.

Reads the cleaned flights (Phase 2 Parquet) and writes one small Parquet file per day
into /bigdata_project/stream/staging/flight_date=YYYY-MM-DD/. The streaming job later copies these
files, one day at a time, into a folder that Spark watches, so the flights arrive like a stream.

Columns kept: event_time (scheduled departure as a timestamp, UTC), airline, is_completed, is_late,
arrival_delay, cancelled.

Run:  PYSPARK_PYTHON=python3 python3 phase4_stream_prepare.py 2>&1 | tee ~/bigdata_project/logs/phase4_stream_prepare.log
"""
from pyspark.sql import SparkSession, functions as F

PARQUET = "hdfs://localhost:9000/bigdata_project/processed/flights_clean_parquet"
STAGING = "hdfs://localhost:9000/bigdata_project/stream/staging"

spark = (SparkSession.builder.master("local[2]").appName("phase4_stream_prepare")
         .config("spark.driver.memory", "1g").config("spark.sql.shuffle.partitions", "16")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

flights = spark.read.parquet(PARQUET)
minutes = (F.col("scheduled_departure") / 100).cast("int") * 60 + F.col("scheduled_departure") % 100
events = flights.select(
    F.col("flight_date"),
    (F.col("flight_date").cast("timestamp").cast("long") + minutes * 60).cast("timestamp").alias("event_time"),
    "airline",
    F.col("is_completed").cast("int").alias("is_completed"),
    F.col("is_late").cast("int").alias("is_late"),
    F.col("arrival_delay").cast("int").alias("arrival_delay"),
    F.col("cancelled").cast("int").alias("cancelled"))

# one file per day: every date lives in exactly one partition of the shuffle
(events.repartition("flight_date").write.mode("overwrite").partitionBy("flight_date").parquet(STAGING))

days = spark.read.parquet(STAGING).select("flight_date").distinct().count()
rows = spark.read.parquet(STAGING).count()
print(f"staging: {days} days, {rows} flights")
spark.stop()
