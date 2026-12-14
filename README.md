# U.S. Domestic Flight Delays and Cancellations: Big Data Analytics Project

Dataset: 2015 Flight Delays and Cancellations (https://www.kaggle.com/datasets/usdot/flight-delays), 5,819,079 flights, 565 MiB.
Tools: HDFS, PySpark (SQL, DataFrame, RDD), Hadoop Streaming MapReduce on YARN, Pandas, Spark MLlib, Spark Structured Streaming.

## 1. Environment

| Part | Phases 1-3 and Phase 4 streaming | Phase 4 MLlib notebook |
|---|---|---|
| Where | CentOS 7 virtual machine (VirtualBox), 6 cores, 3.7 GB RAM | Google Colab |
| Hadoop | 3.3.1, pseudo-distributed, `hdfs://localhost:9000` | not used (reads Parquet from Google Drive) |
| Spark | 3.1.2 (pip) | 3.5.3 (pip, installed by the notebook) |
| Python | 3.8 (`python3`; `python` is 2.7 on the VM) | Colab default |
| Libraries | `requirements.txt` | `requirements_phase4_ml.txt` |

## 2. Setup on the VM

1. Install Java 1.8, Hadoop 3.3.1 and Python 3.8, then `pip3 install -r requirements.txt`.
2. Start HDFS (`start-dfs.sh`). Start YARN (`start-yarn.sh`) only for the MapReduce runs.
3. Put the three Kaggle files (`flights.csv`, `airlines.csv`, `airports.csv`) into HDFS under `/bigdata_project/raw/{flights,airlines,airports}`. The commands and their output are in `logs/phase1_hdfs_upload.log`, `logs/phase1_verify.log` and `logs/phase1_fsck.log`.
4. Copy this repository to `~/bigdata_project` so that the scripts are in `~/bigdata_project/scripts`.
5. Put a local copy of the raw file at `~/bigdata_project/data/flights.csv`. Phase 3 builds its 10 / 25 / 50 / 100 percent files from it (in `~/bigdata_project/data/benchmark/`) and Pandas reads them from there.
6. Always use `python3`. Run Spark scripts as `PYSPARK_PYTHON=python3 python3 <script>`.

## 3. Repository layout

| Folder | Content |
|---|---|
| `report/` | Final report (PDF) |
| `notebooks/` | Executed notebooks with their outputs: `02_cleaning_eda_run_final.ipynb`, `03_mapreduce_vs_spark.ipynb`, `04_Phase_ML.ipynb`, `04_structured_streaming.ipynb` |
| `scripts/` | Python and shell scripts: `mapper.py`, `combiner.py`, `reducer.py` (Task 1), `mapper_task2.py`, `combiner_task2.py`, `reducer_task2.py` (Task 2), `phase3_*` benchmark and run scripts, `phase2_verify.py` (read-only check of the Phase 2 result), `phase4_stream_prepare.py`, `phase4_stream.py` |
| `logs/` | Terminal execution logs of the scripts |
| `output/` | Result CSV files and `figures/` (charts), `phase4/` (ML results and charts) |
| `docs/` | Documentation of every phase |
| `flights_clean_parquet` | Link to the cleaned data (Phase 2 Parquet), which is too large for the repository |

## 4. How to run

**Phase 1.** Storage in HDFS (step 3 above). Documentation: `docs/Phase1_Documentation.md`.

**Phase 2.** Run `notebooks/02_cleaning_eda_run_final.ipynb` (PySpark, local mode). It reads `/bigdata_project/raw/flights` and writes `/bigdata_project/processed/flights_clean_parquet` (47 columns, Parquet). It was executed in Jupyter, so its outputs are stored in the notebook. `scripts/phase2_verify.py` re-opens the saved Parquet and prints the check numbers (`logs/phase2_verify.log`):
```
{ hdfs dfs -ls -R /bigdata_project/processed; hdfs dfs -du -s -h /bigdata_project/processed; PYSPARK_PYTHON=python3 python3 scripts/phase2_verify.py; } 2>&1 | tee logs/phase2_verify.log
```

**Phase 3** (MapReduce against Pandas, PySpark RDD and PySpark DataFrame). Start YARN for the MapReduce steps and stop it for the Spark and Pandas steps.
```
bash scripts/phase3_prepare_sizes.sh 2>&1 | tee logs/phase3_prepare.log
bash scripts/phase3_run_mapreduce.sh 2>&1 | tee logs/phase3_mapreduce.log                 # Task 1, YARN on
PYSPARK_PYTHON=python3 python3 scripts/phase3_benchmark.py 2>&1 | tee logs/phase3_benchmark.log
bash scripts/phase3_task2_run_mapreduce.sh 2>&1 | tee logs/phase3_task2_mapreduce.log      # Task 2, YARN on
PYSPARK_PYTHON=python3 python3 scripts/phase3_task2_benchmark.py 2>&1 | tee logs/phase3_task2_benchmark.log   # YARN stopped
```
Then run `notebooks/03_mapreduce_vs_spark.ipynb` to build the tables and charts from the result files.

**Phase 4, track A: MLlib.** Upload the Phase 2 Parquet folder to Google Drive at `My Drive/Big_Data/project/flights_clean_parquet`, open `notebooks/04_Phase_ML.ipynb` in Colab and run all cells (training the three models alone takes about 32 minutes, so plan for roughly an hour or more). Details: `docs/Phase4_MLlib_Documentation.md`.

**Phase 4, track B: Structured Streaming (additional work).**
```
PYSPARK_PYTHON=python3 python3 scripts/phase4_stream_prepare.py 2>&1 | tee logs/phase4_stream_prepare.log
PYSPARK_PYTHON=python3 python3 scripts/phase4_stream.py 2.0 2>&1 | tee logs/phase4_stream_2.0.log
PYSPARK_PYTHON=python3 python3 scripts/phase4_stream.py 0.5 2>&1 | tee logs/phase4_stream_0.5.log
```
Details: `docs/Phase4_Streaming_Documentation.md`.

## 5. Notes

- Every Spark script ends with `spark.stop()`.
- The MLlib notebook ran on Colab because the VM has too little free memory for it. All other phases ran on the VM.
- October 2015 uses numeric airport IDs. The airport and route rankings of Phase 2 exclude October. The ML notebook recovers most of those IDs from the timetable (see the report and `docs/Phase4_MLlib_Documentation.md`).
