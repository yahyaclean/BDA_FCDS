"""
Phase 3 - the same task with Pandas, PySpark RDD and PySpark DataFrame:
average arrival delay per airline (completed flights), on 10 / 25 / 50 / 100 percent of the data.
Each method is run 3 times per size; the time includes reading the data.
The result of every method is compared with the others and with the MapReduce result.

Run:  PYSPARK_PYTHON=python3 python3 phase3_benchmark.py 2>&1 | tee ~/bigdata_project/logs/phase3_benchmark.log
"""
import os
import time
import pandas as pd

SIZES = [10, 25, 50, 100]
RUNS = 3
LOCAL_CSV = os.path.expanduser("~/bigdata_project/data/benchmark/flights_{}.csv")
HDFS_DIR = "hdfs://localhost:9000/bigdata_project/benchmark/size_{}"
OUT = os.path.expanduser("~/bigdata_project/output")
os.makedirs(OUT + "/phase3_results", exist_ok=True)

timings = []          # method, size_pct, run, seconds
results = {}          # (method, size) -> {airline: average delay}


def timed(method, size, run, function):
    start = time.time()
    answer = function(size)
    timings.append({"method": method, "size_pct": size, "run": run, "seconds": round(time.time() - start, 2)})
    results[(method, size)] = answer
    print(f"{method}, {size}%, run {run}: {timings[-1]['seconds']} s", flush=True)


# ---------------------------------------------------------------- Pandas (runs first, before Spark takes memory)
def pandas_average(size):
    data = pd.read_csv(LOCAL_CSV.format(size), usecols=["AIRLINE", "ARRIVAL_DELAY"], dtype={"AIRLINE": "category"})
    data = data.dropna(subset=["ARRIVAL_DELAY"])
    return data.groupby("AIRLINE", observed=True)["ARRIVAL_DELAY"].mean().to_dict()


for size in SIZES:
    for run in range(1, RUNS + 1):
        timed("Pandas", size, run, pandas_average)

# ---------------------------------------------------------------- PySpark
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[2]").appName("phase3_benchmark")
         .config("spark.driver.memory", "1g").config("spark.sql.shuffle.partitions", "16").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext


def parse_line(line):
    f = line.split(",")
    if len(f) < 23 or f[0] == "YEAR" or f[22] == "":
        return []
    return [(f[4], (int(f[22]), 1))]


def rdd_average(size):
    totals = (sc.textFile(HDFS_DIR.format(size)).flatMap(parse_line)
              .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])).collect())
    return {airline: s / n for airline, (s, n) in totals}


def dataframe_average(size):
    rows = (spark.read.csv(HDFS_DIR.format(size), header=True)
            .select(F.col("AIRLINE").alias("airline"), F.col("ARRIVAL_DELAY").cast("int").alias("delay"))
            .filter("delay IS NOT NULL").groupBy("airline").agg(F.avg("delay").alias("avg_delay")).collect())
    return {r["airline"]: r["avg_delay"] for r in rows}


# warm-up on the smallest size, not counted: starts the Spark workers and loads the code
rdd_average(10)
dataframe_average(10)

for size in SIZES:
    for run in range(1, RUNS + 1):
        timed("PySpark RDD", size, run, rdd_average)
        timed("PySpark DataFrame", size, run, dataframe_average)

spark.stop()

# ---------------------------------------------------------------- results
pd.DataFrame(timings).to_csv(OUT + "/phase3_timing_other.csv", index=False)
for (method, size), answer in results.items():
    name = method.lower().replace(" ", "_")
    pd.Series(answer).sort_index().to_csv(f"{OUT}/phase3_results/{name}_{size}.tsv", sep="\t", header=False)

print("\nCorrectness: largest difference between methods, per input size")
for size in SIZES:
    answers = {m: results[(m, size)] for m in ("Pandas", "PySpark RDD", "PySpark DataFrame")}
    mr_file = f"{OUT}/phase3_results/mapreduce_{size}.tsv"
    if os.path.exists(mr_file):
        answers["MapReduce"] = {a: float(v) for a, v in (line.split("\t") for line in open(mr_file).read().splitlines())}
    reference = answers["PySpark DataFrame"]
    worst = max(abs(a[k] - reference[k]) for a in answers.values() for k in reference if k in a)
    same_airlines = all(set(a) == set(reference) for a in answers.values())
    print(f"  {size}%: methods compared = {list(answers)}, same airlines = {same_airlines}, "
          f"largest difference = {worst:.2e}, airlines = {len(reference)}")

print(f"\nAverage time in seconds ({RUNS} runs)")
all_timings = pd.DataFrame(timings)
mr_times = OUT + "/phase3_timing_mapreduce.csv"
if os.path.exists(mr_times):
    all_timings = pd.concat([all_timings, pd.read_csv(mr_times)])
print(all_timings.groupby(["method", "size_pct"])["seconds"].mean().unstack().round(2).to_string())
