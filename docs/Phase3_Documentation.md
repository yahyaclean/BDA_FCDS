# Phase 3 – Distributed Processing and Performance Comparison

## 1. Task

Two tasks are run with the same four methods. Both use completed flights only (flights that have an arrival delay; cancelled and diverted flights are excluded).

| Task | What it computes | Columns used |
|---|---|---|
| **Task 1** | Average arrival delay per airline (14 results) | 2 of 31 |
| **Task 2** | For each airline, origin airport and month: number of flights, average arrival delay and the average of the 5 delay causes (about 13,500 results; an empty cause counts as 0) | 9 of 31 |

Task 1 is simple on purpose, so that the methods can be compared on correctness and time. Task 2 was added because it needs more columns, so the cost of reading and parsing the data matters more.

| Method | Where it runs | Input |
|---|---|---|
| Hadoop Streaming MapReduce (mapper, combiner, reducer in Python) | YARN, 1 node | HDFS |
| PySpark RDD | Spark 3.1.2, `local[2]` (Task 1), `local[4]` (Task 2) | HDFS |
| PySpark DataFrame | Spark 3.1.2, `local[2]` (Task 1), `local[4]` (Task 2) | HDFS |
| Pandas 1.3.2 | One Python process | Local copy of the same file |

Environment: CentOS 7 virtual machine with 6 cores and 3.7 GB RAM, Hadoop 3.3.1, Python 3.8.11.

## 2. Input sizes

Each method was run on 10%, 25%, 50% and 100% of `flights.csv`. The smaller files take every Nth flight, so they cover the whole year (header kept). They are stored in HDFS under `/bigdata_project/benchmark/`.

| Size | Flights | File size |
|---|---|---|
| 10% (every 10th flight) | 581,908 | 56.5 MiB |
| 25% (every 4th flight) | 1,454,770 | 141.2 MiB |
| 50% (every 2nd flight) | 2,909,540 | 282.5 MiB |
| 100% | 5,819,079 | 565.0 MiB |

## 3. MapReduce design (Task 1)

- **Mapper** (`mapper.py`): reads each CSV line, skips the header and any line without an arrival delay, and emits `airline <TAB> delay,1`.
- **Combiner** (`combiner.py`): runs on the mapper side and adds up `sum,count` per airline, so only a few records are sent over the network.
- **Reducer** (`reducer.py`): adds the `sum,count` pairs of each airline and writes the average (sum / count). One reducer is used.
- The job runs with Hadoop Streaming (`hadoop-streaming-3.3.1.jar`), reading from and writing to HDFS.

## 4. Task 1 results

Average time in seconds over 3 runs. The time includes reading the data.

| Method | 10% | 25% | 50% | 100% |
|---|---|---|---|---|
| MapReduce | 23.86 | 18.95 | 20.28 | 34.74 |
| PySpark RDD | 0.77 | 1.79 | 4.09 | 7.24 |
| PySpark DataFrame | 0.68 | 1.05 | 1.79 | 3.34 |
| Pandas | 0.41 | 1.04 | 1.68 | 3.41 |

Slowdown when the data grows from 10% to 100% (10 times more data): MapReduce 1.5 times, PySpark DataFrame 4.9 times, Pandas 8.3 times, PySpark RDD 9.4 times.

![Time against input size](figures/10_time_vs_input_size.png)

![Time on the full data](figures/11_time_full_data.png)

## 5. Task 1 correctness

- At every input size, all four methods return the same 14 airline averages. The largest difference between methods is 0.
- At 100%, the result matches the airline table from Phase 2 (question Q1) for all 14 airlines (for example NK 14.47, F9 12.50, DL 0.19, AS −0.98 minutes).
- All 12 MapReduce jobs finished successfully.

## 6. Task 1 MapReduce counters (100%, last run)

| Counter | Value |
|---|---|
| Map input records | 5,819,080 (flights plus the header) |
| Map output records | 5,714,008 (completed flights) |
| Combine input / output records | 5,714,008 / 68 |
| Reduce input records | 68 |
| Map tasks (data-local) | 5 (5) |

The 105,071 flights without an arrival delay (89,884 cancelled plus 15,187 diverted) were dropped by the mapper, the same number found in Phase 2. The combiner reduced 5.7 million records to 68 before the reducer.

## 7. Task 1 analysis

- **MapReduce is the slowest at every size** (34.7 s against 3.3 s for the DataFrame at 100%, about 10 times). Its time is almost flat between 10% and 50% (19 to 24 s), which shows a large fixed cost to start a job on YARN. The cost per record is small: it only becomes 1.5 times slower when the data is 10 times bigger. At 565 MB the fixed cost dominates, and we did not reach a data size where MapReduce would catch up.
- **PySpark DataFrame and Pandas are close, and Pandas is not slower.** At 100% the averages are 3.3 s and 3.4 s. By median (the middle of the 3 runs, which ignores the slow first run) Pandas is faster at every size, for example 2.4 s against 3.3 s at 100%. The data fits in memory on this machine, and Pandas only reads the two columns it needs. A larger advantage for Spark would need data larger than memory, which this dataset is not.
- **The RDD is about twice as slow as the DataFrame** (7.2 s against 3.3 s). The RDD code splits every line into its 31 fields in Python, while the DataFrame reads only the two needed columns inside Spark's engine. This explanation is based on how the two APIs work; it was not measured separately.
- **First runs are slower.** The first MapReduce run (33.3 s at 10%, 42.6 s at 100%) and the first Pandas run (5.5 s at 100%) are slower than the next two. This is probably start-up and file caching. The averages include these first runs.

## 8. Task 2 (9 columns)

### 8.1 MapReduce design

- **Mapper** (`mapper_task2.py`): skips the header and flights without an arrival delay, and emits `airline|origin|month <TAB> arrival delay, 5 cause delays, 1`. An empty cause field counts as 0.
- **Combiner** (`combiner_task2.py`): adds up the 7 numbers per key on the mapper side.
- **Reducer** (`reducer_task2.py`): adds the 7 numbers per key and writes the number of flights, the average arrival delay and the average of each of the 5 causes. One reducer is used.
- Pandas, RDD and DataFrame compute the same 13,516 groups at 100%. The inputs are the same files as in Task 1. Spark used `local[4]`, and YARN was stopped while the Spark and Pandas benchmark ran (it was running for the MapReduce runs).

### 8.2 Results

Average time in seconds over 3 runs (time includes reading the data):

| Method | 10% | 25% | 50% | 100% |
|---|---|---|---|---|
| MapReduce | 25.29 | 21.81 | 24.37 | 40.44 |
| PySpark RDD | 1.31 | 3.45 | 6.01 | 8.72 |
| PySpark DataFrame | 1.02 | 1.17 | 1.68 | 3.35 |
| Pandas | 1.01 | 1.86 | 3.14 | 5.93 |

Median of the 3 runs:

| Method | 10% | 25% | 50% | 100% |
|---|---|---|---|---|
| MapReduce | 21.52 | 21.56 | 24.07 | 38.79 |
| PySpark RDD | 1.34 | 2.94 | 5.18 | 7.60 |
| PySpark DataFrame | 1.02 | 1.13 | 1.67 | 3.33 |
| Pandas | 0.83 | 1.45 | 2.53 | 4.29 |

![Task 2: time against input size](figures/12_task2_time_vs_input_size.png)

Task 2 against Task 1 at 100% (average time): MapReduce 40.4 s against 34.7 s (1.2 times), RDD 8.7 s against 7.2 s (1.2 times), DataFrame 3.35 s against 3.34 s (the same), Pandas 5.9 s against 3.4 s (1.7 times).

### 8.3 Correctness

At every input size the four methods return the same groups and the same numbers (largest difference 0): 13,088 groups at 10%, 13,349 at 25%, 13,454 at 50% and 13,516 at 100%. All 12 MapReduce jobs finished successfully.

### 8.4 MapReduce counters (100%, last run)

| Counter | Value |
|---|---|
| Map input records | 5,819,080 |
| Map output records | 5,714,008 |
| Combine input / output records | 5,714,008 / 17,907 |
| Reduce input / output records | 17,907 / 13,516 |
| Map tasks (data-local) | 6 (6) |

### 8.5 Analysis

- **With more columns the DataFrame is the fastest method from 25% up.** At 100% it takes 3.35 s against 5.9 s for Pandas (3.3 s against 4.3 s by median). At 10% the two are tied by average (1.0 s each), and Pandas is faster by median (0.8 s against 1.0 s). So in Task 2 the crossover is between 10% and 25% of the data.
- **Pandas became slower with the task, the DataFrame did not.** From Task 1 to Task 2 Pandas takes 1.7 times longer at 100%, because it has to parse 9 columns instead of 2. The DataFrame takes the same time (3.3 s). A likely reason is that most of its time goes to reading and splitting every CSV line, which is the same work for both tasks. This was not measured separately.
- **The RDD is slower than the DataFrame at every size** (8.7 s against 3.35 s at 100%), as in Task 1.
- **MapReduce is still the slowest** (40.4 s at 100%, about 12 times the DataFrame). Its time is flat from 10% to 50% (22 to 25 s), so the fixed start-up cost dominates, as in Task 1. Its combiner helps less here: 17,907 records reach the reducer instead of 68, because there are 13,516 keys instead of 14.
- **First runs are slower.** The first Pandas run at 100% is 9.4 s against 4.1 and 4.3 s for the next two, which raises its average. The first MapReduce run at 10% is 33.0 s against about 21.4 s.
- **October airports.** The October flights use numeric airport codes in the raw data (Phase 2). In Task 2 they are kept as separate origin values, the same way in all four methods, so the comparison is fair, but the airport groups for October do not match the IATA codes of the other months.

### 8.6 Limitations of Task 2

- Spark used 4 cores in Task 2 and 2 cores in Task 1, and YARN was stopped during the Task 2 Spark and Pandas runs. The two tasks were therefore not run under exactly the same settings, and Task 1 against Task 2 is only a rough comparison. It was not recorded whether YARN was running during the Task 1 Spark and Pandas runs.
- Only the 4 existing sizes were used (up to 565 MB). The data fits in memory, so the case where Pandas cannot load the data at all was not tested.

## 9. Limitations

- One virtual machine. The results show how the methods behave on this machine, not on a real multi-node cluster, where MapReduce and Spark would spread the work over many machines.
- Spark ran in `local[2]` mode (Task 1) or `local[4]` mode (Task 2) and MapReduce on YARN. The two use different resources, so the comparison is about practical behaviour here, not a lab-controlled test.
- Pandas read a local copy of the file, the others read from HDFS.
- Three runs per size, and the first run is often slower. Averages of 3 runs are a rough estimate.
- The smaller inputs take every Nth flight, so the results on them are not exactly the full-year averages, but all methods used identical files.

## 10. Files

| File | Content |
|---|---|
| `scripts/mapper.py`, `combiner.py`, `reducer.py` | The MapReduce job |
| `scripts/phase3_prepare_sizes.sh` | Creates the four input files and uploads them to HDFS |
| `scripts/phase3_run_mapreduce.sh` | Runs the job 3 times per size and records the time |
| `scripts/phase3_benchmark.py` | Pandas, RDD and DataFrame runs, timing and correctness check |
| `scripts/mapper_task2.py`, `combiner_task2.py`, `reducer_task2.py` | The MapReduce job of Task 2 |
| `scripts/phase3_task2_run_mapreduce.sh` | Runs the Task 2 job 3 times per size and records the time |
| `scripts/phase3_task2_benchmark.py` | Task 2: Pandas, RDD and DataFrame runs, timing and correctness check |
| `notebooks/03_mapreduce_vs_spark.ipynb` | Executed notebook with the tables and charts |
| `logs/phase3_prepare.log`, `phase3_mapreduce.log`, `phase3_benchmark.log` | Terminal logs of Task 1 |
| `logs/phase3_task2_mapreduce.log`, `phase3_task2_benchmark.log` | Terminal logs of Task 2 |
| `output/phase3_timing_mapreduce.csv`, `phase3_timing_other.csv` | All 48 timed runs of Task 1 |
| `output/phase3_task2_timing_mapreduce.csv`, `phase3_task2_timing_other.csv` | All 48 timed runs of Task 2 |
| `output/phase3_results/` | The result of every method at every size |
| `output/figures/10_time_vs_input_size.png`, `11_time_full_data.png`, `12_task2_time_vs_input_size.png` | Charts |
