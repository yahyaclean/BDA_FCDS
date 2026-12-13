#!/bin/bash
# Creates the 10 / 25 / 50 / 100 percent input files (every Nth line, header kept) and uploads them to HDFS.
set -e
SRC=~/bigdata_project/data/flights.csv
DST=~/bigdata_project/data/benchmark
mkdir -p "$DST"

awk 'NR==1 || (NR-2)%10==0' "$SRC" > "$DST/flights_10.csv"    # every 10th flight  = 10%
awk 'NR==1 || (NR-2)%4==0'  "$SRC" > "$DST/flights_25.csv"    # every 4th flight   = 25%
awk 'NR==1 || (NR-2)%2==0'  "$SRC" > "$DST/flights_50.csv"    # every 2nd flight   = 50%
ln -sf "$SRC" "$DST/flights_100.csv"                          # all flights        = 100%

for p in 10 25 50 100; do
    hdfs dfs -mkdir -p /bigdata_project/benchmark/size_$p
    hdfs dfs -put -f "$DST/flights_$p.csv" /bigdata_project/benchmark/size_$p/
    echo "size $p%: $(( $(wc -l < "$DST/flights_$p.csv") - 1 )) flights"
done
hdfs dfs -du -h /bigdata_project/benchmark
