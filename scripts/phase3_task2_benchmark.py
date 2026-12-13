"""
Phase 3, Task 2 (9 columns) - Pandas, PySpark RDD and PySpark DataFrame.
Task 2: for every (airline, origin airport, month) the number of completed flights, the average arrival delay
and the average of the 5 delay causes (a cause that is empty counts as 0). Uses 9 of the 31 columns.
Sizes 10 / 25 / 50 / 100 percent, 3 runs each, time includes reading the data. Spark uses 4 cores.

Run:  PYSPARK_PYTHON=python3 python3 phase3_task2_benchmark.py 2>&1 | tee ~/bigdata_project/logs/phase3_task2_benchmark.log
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
CAUSES = ["AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY", "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY"]
USECOLS = ["AIRLINE", "ORIGIN_AIRPORT", "MONTH", "ARRIVAL_DELAY"] + CAUSES

timings = []          # method, size_pct, run, seconds
results = {}          # (method, size) -> {(airline, origin, month): (count, avg arrival, 5 cause averages)}


def timed(method, size, run, function):
    start = time.time()
    answer = function(size)
    timings.append({"method": method, "size_pct": size, "run": run, "seconds": round(time.time() - start, 2)})
    results[(method, size)] = answer
    print(f"{method}, {size}%, run {run}: {timings[-1]['seconds']} s", flush=True)


# ---------------------------------------------------------------- Pandas (runs first, before Spark takes memory)
def pandas_task2(size):
    data = pd.read_csv(LOCAL_CSV.format(size), usecols=USECOLS, dtype={"AIRLINE": "category", "ORIGIN_AIRPORT": str})
    data = data.dropna(subset=["ARRIVAL_DELAY"])
    data[CAUSES] = data[CAUSES].fillna(0)
    data["ORIGIN_AIRPORT"] = data["ORIGIN_AIRPORT"].astype("category")
    data["one"] = 1
    grouped = data.groupby(["AIRLINE", "ORIGIN_AIRPORT", "MONTH"], observed=True)
    table = grouped[["ARRIVAL_DELAY"] + CAUSES].mean()
    table["flights"] = grouped["one"].sum()
    return {(a, o, int(m)): (int(row["flights"]), *[float(row[c]) for c in ["ARRIVAL_DELAY"] + CAUSES])
            for (a, o, m), row in table.iterrows()}


for size in SIZES:
    for run in range(1, RUNS + 1):
        timed("Pandas", size, run, pandas_task2)

# ---------------------------------------------------------------- PySpark
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.master("local[4]").appName("phase3_task2_benchmark")
         .config("spark.driver.memory", "1g").config("spark.sql.shuffle.partitions", "16").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext


def parse_line(line):
    f = line.split(",")
    if len(f) < 31 or f[0] == "YEAR" or f[22] == "":
        return []
    values = [int(float(f[22]))] + [int(float(x)) if x != "" else 0 for x in f[26:31]] + [1]
    return [((f[4], f[7], int(f[1])), tuple(values))]


def rdd_task2(size):
    totals = (sc.textFile(HDFS_DIR.format(size)).flatMap(parse_line)
              .reduceByKey(lambda a, b: tuple(x + y for x, y in zip(a, b))).collect())
    return {key: (v[6], *[x / v[6] for x in v[:6]]) for key, v in totals}


def dataframe_task2(size):
    df = spark.read.csv(HDFS_DIR.format(size), header=True)
    columns = [F.col("AIRLINE").alias("airline"), F.col("ORIGIN_AIRPORT").alias("origin"),
               F.col("MONTH").cast("int").alias("month"), F.col("ARRIVAL_DELAY").cast("int").alias("arr")]
    columns += [F.coalesce(F.col(c).cast("int"), F.lit(0)).alias(c) for c in CAUSES]
    rows = (df.select(*columns).filter("arr IS NOT NULL").groupBy("airline", "origin", "month")
            .agg(F.count("*").alias("flights"), F.avg("arr").alias("a0"), *[F.avg(c).alias(f"a_{c}") for c in CAUSES])
            .collect())
    return {(r["airline"], r["origin"], r["month"]):
            (r["flights"], r["a0"], *[r[f"a_{c}"] for c in CAUSES]) for r in rows}


# warm-up on the smallest size, not counted
rdd_task2(10)
dataframe_task2(10)

for size in SIZES:
    for run in range(1, RUNS + 1):
        timed("PySpark RDD", size, run, rdd_task2)
        timed("PySpark DataFrame", size, run, dataframe_task2)

spark.stop()

# ---------------------------------------------------------------- results
pd.DataFrame(timings).to_csv(OUT + "/phase3_task2_timing_other.csv", index=False)
for (method, size), answer in results.items():
    name = method.lower().replace(" ", "_")
    rows = [(a, o, m) + v for (a, o, m), v in sorted(answer.items(), key=lambda kv: (kv[0][0], kv[0][1], kv[0][2]))]
    pd.DataFrame(rows).to_csv(f"{OUT}/phase3_results/task2_{name}_{size}.tsv", sep="\t", header=False, index=False)


def read_mapreduce(path):
    answer = {}
    for line in open(path).read().splitlines():
        key, count, *averages = line.split("\t")
        airline, origin, month = key.split("|")
        answer[(airline, origin, int(month))] = (int(count), *[float(x) for x in averages])
    return answer


print("\nCorrectness (Task 2): per input size")
for size in SIZES:
    answers = {m: results[(m, size)] for m in ("Pandas", "PySpark RDD", "PySpark DataFrame")}
    mr_file = f"{OUT}/phase3_results/task2_mapreduce_{size}.tsv"
    if os.path.exists(mr_file):
        answers["MapReduce"] = read_mapreduce(mr_file)
    reference = answers["PySpark DataFrame"]
    same_keys = all(set(a) == set(reference) for a in answers.values())
    worst = max(abs(x - y) for a in answers.values() for k in reference if k in a for x, y in zip(a[k], reference[k]))
    print(f"  {size}%: methods compared = {list(answers)}, same groups = {same_keys}, "
          f"groups = {len(reference)}, largest difference = {worst:.2e}")

print(f"\nAverage time in seconds ({RUNS} runs)")
all_timings = pd.DataFrame(timings)
mr_times = OUT + "/phase3_task2_timing_mapreduce.csv"
if os.path.exists(mr_times):
    all_timings = pd.concat([all_timings, pd.read_csv(mr_times)])
print(all_timings.groupby(["method", "size_pct"])["seconds"].mean().unstack().round(2).to_string())
