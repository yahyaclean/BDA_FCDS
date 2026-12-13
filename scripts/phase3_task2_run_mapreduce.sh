#!/bin/bash
# Task 2 (9 columns): Hadoop Streaming job on every input size, 3 times each, with timing.
# Needs mapper_task2.py, combiner_task2.py, reducer_task2.py in ~/bigdata_project/scripts and the size_N folders already in HDFS (Task 1).
# Run:  bash phase3_task2_run_mapreduce.sh 2>&1 | tee ~/bigdata_project/logs/phase3_task2_mapreduce.log
HADOOP_HOME=${HADOOP_HOME:-$(dirname "$(dirname "$(readlink -f "$(which hadoop)")")")}
JAR=$(find "$HADOOP_HOME/share/hadoop/tools/lib" -name 'hadoop-streaming-*.jar' | head -1)
PY=$(which python3)
S=~/bigdata_project/scripts
OUT=~/bigdata_project/output
mkdir -p "$OUT/phase3_results"
echo "method,size_pct,run,seconds" > "$OUT/phase3_task2_timing_mapreduce.csv"

for size in 10 25 50 100; do
    for run in 1 2 3; do
        hdfs dfs -rm -r -f -skipTrash /bigdata_project/output/mr_task2_$size > /dev/null 2>&1
        start=$(date +%s.%N)
        hadoop jar "$JAR" \
            -D mapreduce.job.reduces=1 \
            -files "$S/mapper_task2.py,$S/combiner_task2.py,$S/reducer_task2.py" \
            -mapper "$PY mapper_task2.py" -combiner "$PY combiner_task2.py" -reducer "$PY reducer_task2.py" \
            -input /bigdata_project/benchmark/size_$size \
            -output /bigdata_project/output/mr_task2_$size
        end=$(date +%s.%N)
        secs=$(awk -v a="$start" -v b="$end" 'BEGIN {printf "%.2f", b - a}')
        echo "MapReduce,$size,$run,$secs" >> "$OUT/phase3_task2_timing_mapreduce.csv"
        echo ">>> Task 2 MapReduce size=$size% run=$run: $secs s"
    done
    hdfs dfs -cat /bigdata_project/output/mr_task2_$size/part-* > "$OUT/phase3_results/task2_mapreduce_$size.tsv"
done
echo "done"; cat "$OUT/phase3_task2_timing_mapreduce.csv"
