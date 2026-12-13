# Phase 4 – Real-Time Analytics with Spark Structured Streaming

Notebook: `04_structured_streaming.ipynb` (executed, outputs preserved). Engine: PySpark 3.1.2, local mode (2 cores, 1 GB driver). Input: the cleaned flights of Phase 2 (`hdfs://localhost:9000/bigdata_project/processed/flights_clean_parquet`, 5,819,079 rows). Figures: `~/bigdata_project/output/figures/` (13 to 15).

## 1. Goal and track

The advanced analytics track of this project is **Structured Streaming**: window analysis of the flights over event time, and the latency of the stream. The 2015 data is a historical file, so the stream is a replay (section 2). The question answered is where and when delays happen as the flights arrive, using the same flights and the same definitions as Phase 2.

## 2. Design

| Part | What it does |
|---|---|
| `phase4_stream_prepare.py` | Reads the cleaned flights and writes one small Parquet file per day (365 files, 5,819,079 flights) to `/bigdata_project/stream/staging/`. Columns kept: event time (scheduled departure as a timestamp), airline, `is_completed`, `is_late`, `arrival_delay`, `cancelled`. |
| `phase4_stream.py` (replay) | Every N seconds, copies the next day-file into a folder that Spark watches. The file is copied outside the folder and then renamed into it, so Spark only ever sees complete files. |
| `phase4_stream.py` (stream) | Spark Structured Streaming reads the new files in micro-batches (trigger 1 second) and groups the flights into **1-hour tumbling event-time windows per airline**, with a **1-hour watermark**. Per window it counts flights, completed flights, cancelled flights, late arrivals (15+ minutes), the sum of the arrival delay minutes and the number of flights with an arrival delay. Output mode is `update`. |
| Check | After the replay, the same aggregation is computed in batch mode on the full Parquet and compared with the stream result. |

Two runs were made: a day-file every **2.0 seconds** and a day-file every **0.5 seconds**. Each result is written to `output/phase4_stream_windows_<N>.csv` (one row per window and airline) and `output/phase4_stream_latency_<N>.csv` (one row per micro-batch).

**Latency measures.** *Processing time* is the time Spark spent on a micro-batch (`triggerExecution` in the progress report). *End-to-end latency* is the time from the arrival of the newest day-file of the batch to the end of the batch, measured on the machine's clock.

## 3. Correctness

| Run | Run time | Micro-batches | Windows (batch mode / stream) | Windows in only one | Largest difference |
|---|---|---|---|---|---|
| 2.0 s | 782 s | 693 | 99,024 / 99,024 | 0 | 0 |
| 0.5 s | 241 s | 221 | 99,024 / 99,024 | 0 | 0 |

The totals from the stream are the Phase 2 numbers: 5,819,079 flights, 5,714,008 completed, 89,884 cancelled and 1,063,439 late. The watermark dropped no data, and the 14 airline average delays computed from the stream windows equal the airline table of Phases 2 and 3.

## 4. Window analysis results

**By hour of the day** (figure 13). Nearly all flights depart between 05:00 and 23:00, with about 330,000 to 410,000 flights per hour from 06:00 to 19:00. The late rate rises through the day, from 7.3% for flights at 05:00 (9.0% at 06:00) to about 26% for flights at 19:00 and 20:00 (the highest is 26.3% at 20:00), then falls in the last hours. Hours 0 to 4 have 22,546 flights together, so their rates are not reliable.

**Over the year** (figure 14). The late rate changes strongly from day to day, from 6.4% on 13 October to 49.3% on 4 January. The worst days are 4 and 3 January (49.3% and 45.2%), 30, 29 and 27 December (about 40% to 44%) and 1 March (41.3%). The days with the most cancellations are 27 January (2,884), 5 March (2,858) and 2 February (2,799). The seven-day average is high in winter and summer and low in autumn.

**By airline.** From the stream windows alone: NK has the highest late rate (29.71%), then F9 (26.16%); HA has the lowest (11.33%); MQ cancels the most flights (5.10%). These equal the batch results of Phase 2.

![Flights and late rate by hour](figures/13_stream_by_hour.png)

![Late rate per day](figures/14_stream_daily_late_rate.png)

## 5. Latency results

| | Day-file every 2.0 s | Day-file every 0.5 s |
|---|---|---|
| Micro-batches with data | 364 | 215 |
| Flights per batch (median / max) | 16,380 / 32,175 | 28,775 / 123,581 |
| Processing time, median (95th percentile) | 0.76 s (1.57 s) | 1.02 s (1.85 s) |
| End-to-end latency, median (95th percentile) | 1.27 s (2.07 s) | 1.11 s (1.95 s) |
| End-to-end latency, maximum | 5.03 s | 5.89 s |
| Throughput, median | 18,480 flights/s | 27,551 flights/s |
| Batches with more than one day | 0% | 56% |

![End-to-end latency of every micro-batch](figures/15_stream_latency.png)

## 6. Analysis

- **Latency is about one second.** With a day-file every 2.0 seconds, Spark finishes each batch before the next file arrives. The median end-to-end latency is 1.27 s and the 95th percentile is 2.07 s.
- **A faster stream did not increase the latency.** When files arrive 4 times faster, Spark puts several days into one micro-batch (up to 123,581 flights, more than one day in 56% of batches). The median latency is 1.11 s. Larger batches use the machine better (about 27,500 flights per second against 18,500), which is why the run took 241 s instead of 782 s.
- **The first batch is the slowest** (5.0 s and 5.9 s), because of start-up of the stream.
- **Delays build up during the day.** The late rate is 7.3% for the first departures and about 26% in the evening. This agrees with the Phase 2 finding that late aircraft are the largest delay cause: a delay in the morning is passed on to the aircraft's later flights.
- **A few days drive the pattern.** The worst days of the year have late rates of 40% to 49%, against about 6% to 7% on the best days, so a few days of bad weather or holiday traffic move the monthly figures.
- **The stream gives the batch answers.** Every window count equals the batch count, so streaming here costs no accuracy.

## 7. Limitations

- The stream is a replay of 2015 data, one file per day, in date order. It is a simulation, not a live feed. Because the files arrive in order, no flight was late for its window, so the watermark was not tested with late data.
- One virtual machine (Spark 3.1.2, `local[2]`). The latency numbers describe this machine only.
- End-to-end latency of a batch with several days is measured from its newest file, so it is an underestimate for the older days of that batch.
- Latency is measured on the machine's clock from the file copy to the end of the batch function. It does not include producing the data in a real system.
- The check against batch mode confirms the streaming aggregation, not the cleaning, which is described in Phase 2.
- Only two arrival rates (2.0 s and 0.5 s) were tested, and each was run once.

## 8. Files

| File | Content |
|---|---|
| `scripts/phase4_stream_prepare.py` | Writes the day-files to HDFS |
| `scripts/phase4_stream.py` | Replay, streaming query, latency, check against batch mode |
| `notebooks/04_structured_streaming.ipynb` | Executed notebook with the tables and charts |
| `logs/phase4_stream_prepare.log`, `phase4_stream_2.0.log`, `phase4_stream_0.5.log` | Terminal logs |
| `output/phase4_stream_windows_2.0.csv`, `phase4_stream_windows_0.5.csv` | Window results (99,024 rows each) |
| `output/phase4_stream_latency_2.0.csv`, `phase4_stream_latency_0.5.csv` | Latency of every micro-batch |
| `output/figures/13_stream_by_hour.png`, `14_stream_daily_late_rate.png`, `15_stream_latency.png` | Charts |
