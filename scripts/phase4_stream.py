"""
Phase 4 - Structured Streaming: window analysis of the flights and latency.

A replay loop copies one day-file every INTERVAL seconds from the staging folder into the folder
that Spark Structured Streaming watches. The stream groups the flights into 1-hour event-time windows
per airline (event time = scheduled departure) with a 1-hour watermark and counts flights, cancellations,
late arrivals and delay minutes. After the replay, the result is checked against the same aggregation
done in batch mode on the full data.

Run:  PYSPARK_PYTHON=python3 python3 phase4_stream.py 2.0 2>&1 | tee ~/bigdata_project/logs/phase4_stream_2.0.log
      (the number is the seconds between two day-files; the second experiment uses 0.5)
"""
import calendar
import os
import sys
import time
import pandas as pd
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, TimestampType, StringType, IntegerType

INTERVAL = float(sys.argv[1]) if len(sys.argv) > 1 else 2.0
TAG = sys.argv[1] if len(sys.argv) > 1 else "2.0"
BASE = "hdfs://localhost:9000/bigdata_project/stream"
STAGING, INCOMING, CHECKPOINT = BASE + "/staging", BASE + "/incoming_" + TAG, BASE + "/checkpoint_" + TAG
TEMP = BASE + "/copying_" + TAG            # files are copied here first, outside the watched folder
PARQUET = "hdfs://localhost:9000/bigdata_project/processed/flights_clean_parquet"
OUT = os.path.expanduser("~/bigdata_project/output")

spark = (SparkSession.builder.master("local[2]").appName("phase4_stream")
         .config("spark.driver.memory", "1g").config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.streaming.numRecentProgressUpdates", "2000").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
print("Spark", spark.version, "| seconds between day-files:", INTERVAL, flush=True)

# ---------------------------------------------------------------- Hadoop file system through the JVM
jvm = spark._jvm
Path = jvm.org.apache.hadoop.fs.Path
conf = spark._jsc.hadoopConfiguration()
fs = Path(BASE).getFileSystem(conf)
for folder in (INCOMING, CHECKPOINT, TEMP):
    fs.delete(Path(folder), True)
fs.mkdirs(Path(INCOMING))
fs.mkdirs(Path(TEMP))

day_dirs = sorted(s.getPath().getName() for s in fs.listStatus(Path(STAGING)) if s.getPath().getName().startswith("flight_date="))
print("day-files to replay:", len(day_dirs), flush=True)

# ---------------------------------------------------------------- the streaming query
schema = StructType([StructField("event_time", TimestampType()), StructField("airline", StringType()),
                     StructField("is_completed", IntegerType()), StructField("is_late", IntegerType()),
                     StructField("arrival_delay", IntegerType()), StructField("cancelled", IntegerType())])

stream = spark.readStream.schema(schema).parquet(INCOMING)
windows = (stream.withWatermark("event_time", "1 hour")
           .groupBy(F.window("event_time", "1 hour").alias("w"), "airline")
           .agg(F.count("*").alias("flights"), F.sum("is_completed").alias("completed"),
                F.sum("cancelled").alias("cancelled"), F.sum("is_late").alias("late"),
                F.sum("arrival_delay").alias("delay_sum"), F.count("arrival_delay").alias("delay_n")))

state = {}            # (window start in epoch seconds, airline) -> counts, the latest update of each window
batches = {}          # batch id -> when the batch finished, newest day in it, rows updated
arrival = {}          # day -> time when its file arrived in the watched folder


def handle_batch(df, batch_id):
    rows = df.select(F.col("w.start").cast("long").alias("ws"), "airline", "flights", "completed", "cancelled",
                     "late", "delay_sum", "delay_n").collect()
    for r in rows:
        state[(r["ws"], r["airline"])] = (r["flights"], r["completed"], r["cancelled"], r["late"], r["delay_sum"], r["delay_n"])
    newest_day = max((r["ws"] for r in rows), default=None)
    batches[batch_id] = {"finished": time.time(), "newest_day": None if newest_day is None else newest_day // 86400,
                         "windows_updated": len(rows)}


query = (windows.writeStream.outputMode("update").foreachBatch(handle_batch)
         .option("checkpointLocation", CHECKPOINT).trigger(processingTime="1 second").start())

# ---------------------------------------------------------------- replay: one day-file every INTERVAL seconds
start_replay = time.time()
for i, name in enumerate(day_dirs, 1):
    day = calendar.timegm(time.strptime(name.split("=")[1], "%Y-%m-%d")) // 86400   # days since 1970 (UTC)
    part = [f.getPath() for f in fs.listStatus(Path(STAGING + "/" + name)) if f.getPath().getName().startswith("part-")][0]
    temp, final = Path(TEMP + "/" + name.split("=")[1] + ".parquet"), Path(INCOMING + "/day_" + name.split("=")[1] + ".parquet")
    jvm.org.apache.hadoop.fs.FileUtil.copy(fs, part, fs, temp, False, conf)
    fs.rename(temp, final)                      # the file shows up in the watched folder complete
    arrival[day] = time.time()
    if i % 50 == 0:
        print(f"  replayed {i} of {len(day_dirs)} days", flush=True)
    time.sleep(INTERVAL)

query.processAllAvailable()
replay_seconds = time.time() - start_replay
progress = query.recentProgress
query.stop()
print(f"replay and processing finished in {replay_seconds:.0f} s, {len(progress)} micro-batches", flush=True)

# ---------------------------------------------------------------- results
result = pd.DataFrame([(ws, a) + v for (ws, a), v in state.items()],
                      columns=["window_start", "airline", "flights", "completed", "cancelled", "late", "delay_sum", "delay_n"])
result["window_start"] = pd.to_datetime(result["window_start"], unit="s", utc=True).dt.strftime("%Y-%m-%d %H:%M:%S")
result = result.sort_values(["window_start", "airline"])
result.to_csv(f"{OUT}/phase4_stream_windows_{TAG}.csv", index=False)

rows = []
for p in progress:
    b = batches.get(p["batchId"])
    if p["numInputRows"] == 0 or b is None or b["newest_day"] not in arrival:
        continue
    rows.append({"batch_id": p["batchId"], "input_rows": p["numInputRows"], "windows_updated": b["windows_updated"],
                 "processing_ms": p["durationMs"].get("triggerExecution"),
                 "end_to_end_s": round(b["finished"] - arrival[b["newest_day"]], 2)})
latency = pd.DataFrame(rows)
latency.to_csv(f"{OUT}/phase4_stream_latency_{TAG}.csv", index=False)

print("\nLatency per micro-batch (", len(latency), "batches with data )")
print(latency[["input_rows", "processing_ms", "end_to_end_s"]].describe().round(2).to_string())

# ---------------------------------------------------------------- check against the same aggregation in batch mode
batch = (spark.read.parquet(PARQUET)
         .select((F.col("flight_date").cast("timestamp").cast("long") +
                  ((F.col("scheduled_departure") / 100).cast("int") * 60 + F.col("scheduled_departure") % 100) * 60
                  ).cast("timestamp").alias("event_time"), "airline", "is_completed", "is_late", "arrival_delay", "cancelled")
         .groupBy(F.window("event_time", "1 hour").alias("w"), "airline")
         .agg(F.count("*").alias("flights"), F.sum("is_completed").alias("completed"), F.sum("cancelled").alias("cancelled"),
              F.sum("is_late").alias("late"), F.sum("arrival_delay").alias("delay_sum"), F.count("arrival_delay").alias("delay_n"))
         .select(F.date_format(F.col("w.start"), "yyyy-MM-dd HH:mm:ss").alias("window_start"), "airline", "flights", "completed",
                 "cancelled", "late", "delay_sum", "delay_n").toPandas())
cols = ["flights", "completed", "cancelled", "late", "delay_sum", "delay_n"]
merged = batch.merge(result, on=["window_start", "airline"], how="outer", suffixes=("_batch", "_stream"), indicator=True)
only_one_side = int((merged["_merge"] != "both").sum())
largest = max(float((merged[c + "_batch"] - merged[c + "_stream"]).abs().max()) for c in cols)
print(f"\nCheck against batch mode: windows (batch) = {len(batch)}, windows (stream) = {len(result)}, "
      f"windows in only one of them = {only_one_side}, largest difference in any count = {largest:g}")
print(f"Totals from the stream: flights = {int(result['flights'].sum())}, completed = {int(result['completed'].sum())}, "
      f"cancelled = {int(result['cancelled'].sum())}, late = {int(result['late'].sum())}")
spark.stop()
