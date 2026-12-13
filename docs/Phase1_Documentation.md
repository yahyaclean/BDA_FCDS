# Phase 1: Problem Definition, Dataset Acquisition and Storage

## 1. Problem definition and significance

Flight delays and cancellations disrupt passengers, airlines and airports. Delayed aircraft cascade into later delays, and passengers lose time and miss connections. This project analyzes a year of US domestic flights to find where, when and why delays happen, and whether a late arrival can be predicted before departure. The answers support scheduling, staffing and planning decisions.

## 2. Analytical questions

1. Which airlines have the highest delay and cancellation rates?
2. Which origin airports and routes are most affected by delays?
3. How do delays vary by month, day of week and scheduled departure hour?
4. Which delay causes (air system, security, airline, late aircraft, weather) account for the most delay minutes?
5. Can we predict, using information known before departure, whether a flight will arrive 15 or more minutes late?

## 3. Dataset profile

- **Name:** 2015 Flight Delays and Cancellations
- **URL:** https://www.kaggle.com/datasets/usdot/flight-delays
- **Original source:** US Department of Transportation, published on Kaggle
- **Coverage:** US domestic flights operated by large air carriers in 2015

| File | Records | Size in HDFS | Role |
|---|---|---|---|
| flights.csv | 5,819,079 | 592,406,591 bytes (565.0 MiB) | Main fact table, one row per flight, 31 columns |
| airlines.csv | 14 | 359 bytes | Lookup: airline code to airline name |
| airports.csv | 322 | 23,867 bytes | Lookup: airport code to name, city, state, coordinates |

Record counts come from `wc -l` minus the header line (5,819,080 / 15 / 323 lines).

The dataset exceeds both recommended minimums: 500,000 records and 200 MB.

**flights.csv columns (31):** YEAR, MONTH, DAY, DAY_OF_WEEK, AIRLINE, FLIGHT_NUMBER, TAIL_NUMBER, ORIGIN_AIRPORT, DESTINATION_AIRPORT, SCHEDULED_DEPARTURE, DEPARTURE_TIME, DEPARTURE_DELAY, TAXI_OUT, WHEELS_OFF, SCHEDULED_TIME, ELAPSED_TIME, AIR_TIME, DISTANCE, WHEELS_ON, TAXI_IN, SCHEDULED_ARRIVAL, ARRIVAL_TIME, ARRIVAL_DELAY, DIVERTED, CANCELLED, CANCELLATION_REASON, AIR_SYSTEM_DELAY, SECURITY_DELAY, AIRLINE_DELAY, LATE_AIRCRAFT_DELAY, WEATHER_DELAY.

## 4. The Five Vs of Big Data

| V | Relevance to this dataset |
|---|---|
| Volume | 5.8 million flight records with 31 attributes (565 MiB), too large to process comfortably with single-machine tools on limited memory. |
| Velocity | About 16,000 flights per day on average (5,819,079 / 365). In reality records arrive continuously; our copy is a historical batch. |
| Variety | Numeric measures (delays, distance), categorical codes (airline, airports, cancellation reason), HHMM-encoded times, and three related tables that must be joined. |
| Veracity | Cancelled and diverted flights have empty time and delay fields, and delay-cause fields are populated only for some flights. Airport code inconsistencies are reported by other users of this dataset. Both are to be quantified in Phase 2. |
| Value | Insights on when, where and why delays occur support better scheduling, staffing and passenger information. |

## 5. HDFS storage structure

Environment: single-node pseudo-distributed Hadoop 3.3.1 (1 DataNode, 1 rack). Data was copied from the shared folder to the VM disk, then uploaded with `hdfs dfs -put`.

```
/bigdata_project
├── raw                                  (Phase 1: untouched source files)
│   ├── flights
│   │   └── flights.csv      565.0 MiB  (5 blocks)
│   ├── airlines
│   │   └── airlines.csv     359 B      (1 block)
│   └── airports
│       └── airports.csv     23.3 KiB   (1 block)
├── processed                            (Phase 2: cleaned data)
│   └── flights_clean_parquet            5,819,079 rows, 47 columns, Parquet
├── benchmark                            (Phase 3: inputs for the performance comparison)
│   ├── size_10/flights_10.csv           56.5 MiB   (every 10th flight)
│   ├── size_25/flights_25.csv           141.2 MiB  (every 4th flight)
│   ├── size_50/flights_50.csv           282.5 MiB  (every 2nd flight)
│   └── size_100/flights_100.csv         565.0 MiB  (all flights)
├── stream                               (Phase 4: Structured Streaming replay)
│   ├── staging/flight_date=YYYY-MM-DD   one Parquet file per day (365 days)
│   └── incoming_*, checkpoint_*         watched folders and checkpoints of the runs
└── output                               (job and analysis results)
    ├── mr_avg_delay_{10,25,50,100}      Phase 3, Task 1: MapReduce results
    └── mr_task2_{10,25,50,100}          Phase 3, Task 2: MapReduce results
```

The `raw` area is the original (bronze) data, `processed` is the cleaned (silver) data, and `output` holds results (gold). The tree above was updated after Phases 2 and 3; the properties below describe the `raw` area as uploaded in Phase 1.

| Property | Value |
|---|---|
| Owner / group | student / supergroup |
| Permissions | drwxr-xr-x (directories), -rw-r--r-- (files) |
| Block size | 134,217,728 bytes (128 MiB) |
| flights.csv blocks | 5 (four of 134,217,728 bytes and one of 55,535,679 bytes) |
| Replication factor | 1 (single DataNode) |
| Total size / files / blocks (`raw`) | 592,430,817 bytes / 3 files / 7 blocks |
| Filesystem health (fsck) | HEALTHY: 0 missing, 0 corrupt, 0 under-replicated blocks |

**Design rationale:** the `raw` area holds the untouched source files, one folder per table so each can be read as its own dataset. `processed`, `benchmark` and `output` keep cleaned data, test inputs and results apart, so raw data is never overwritten.

## 6. Evidence files

| File | Content |
|---|---|
| ~/bigdata_project/logs/phase1_hdfs_upload.log | Directory creation, upload, and HDFS tree |
| ~/bigdata_project/logs/phase1_verify.log | Local line counts, header, HDFS sizes |
| ~/bigdata_project/logs/phase1_fsck.log | Block, replication and health report |

## 7. Items confirmed in Phase 2

- **Duplicates, missing values and invalid records:** 0 exact duplicate rows and 0 invalid records. Empty arrival values (105,071) are all cancelled (89,884) or diverted (15,187) flights.
- **Airport code consistency:** not consistent. 486,165 flights, exactly the flights of October, use numeric airport IDs instead of 3-letter codes.
- **Late arrivals:** 18.61% of completed flights arrived 15 or more minutes late.

Details are in the Phase 2 documentation.
