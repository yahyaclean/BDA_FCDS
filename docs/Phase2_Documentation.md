# Phase 2 – Data Cleaning, Preprocessing and Exploratory Analysis

Notebook: `02_cleaning_eda_run_final.ipynb` (executed, outputs preserved). Engine: PySpark 3.1.2, local mode (2 cores, 1 GB driver). Input: `hdfs://localhost:9000/bigdata_project/raw/flights` (5,819,079 rows, 31 columns). Output: `hdfs://localhost:9000/bigdata_project/processed/flights_clean_parquet` (5,819,079 rows, 47 columns, Parquet). Figures: `~/bigdata_project/output/figures/` (9 PNG files).

## 1. Data audit

Every column was first read as text, so that bad values would be visible instead of silently becoming null.

| Finding | Value |
|---|---|
| Non-numeric text in numeric columns | 0 in every column |
| Empty `departure_time`, `departure_delay` | 86,153 (1.48%) |
| Empty `arrival_delay`, `air_time`, `elapsed_time` | 105,071 (1.81%) |
| Empty `tail_number` | 14,721 (0.25%) |
| Empty `scheduled_time` | 6 |
| Empty `cancellation_reason` | 5,729,195 (98.46%), expected: only cancelled flights have a reason |
| Empty delay-cause columns | 4,755,640 (81.72%), expected: only late flights have causes |

The 105,071 empty arrival values are fully explained by 89,884 cancelled flights and 15,187 diverted flights (89,884 + 15,187 = 105,071). They are real "no arrival happened" cases, not data errors.

## 2. Cleaning (before / after each step)

| Step | Rule | Rows before | Rows after | Removed |
|---|---|---|---|---|
| Duplicates | Exact duplicate rows (all 31 columns identical) | 5,819,079 | 5,819,079 | 0 |
| Invalid records | invalid calendar date | 5,819,079 | 5,819,079 | 0 |
| Invalid records | year not 2015 | 5,819,079 | 5,819,079 | 0 |
| Invalid records | day_of_week does not match the date | 5,819,079 | 5,819,079 | 0 |
| Invalid records | scheduled time missing or bad | 5,819,079 | 5,819,079 | 0 |
| Invalid records | actual times not valid HHMM | 5,819,079 | 5,819,079 | 0 |
| Invalid records | distance missing or not positive | 5,819,079 | 5,819,079 | 0 |
| Invalid records | negative durations | 5,819,079 | 5,819,079 | 0 |
| Invalid records | cancelled flight with arrival data | 5,819,079 | 5,819,079 | 0 |
| Invalid records | cancelled/diverted not 0 or 1 | 5,819,079 | 5,819,079 | 0 |
| Missing values | delay-cause minutes set to 0 for on-time flights | 5,819,079 | 5,819,079 | 0 (values filled) |
| Inconsistencies | airport codes not in airports.csv, flagged | 5,819,079 | 5,819,079 | 0 (flagged) |
| Outliers | IQR rule, flagged | 5,819,079 | 5,819,079 | 0 (flagged) |

**The raw data contains no duplicates and no invalid records.** The nine validation rules were still applied and documented, since the course requires them, and all of them returned 0.

### Missing values
- `is_completed` = 1 for flights that were neither cancelled nor diverted: **5,714,008** of 5,819,079.
- All 1,063,439 late flights (arrival delay of 15+ minutes) have delay-cause minutes filled in. On-time flights had no cause values, so their causes were set to 0 (only for completed flights). Cancelled and diverted flights keep empty causes.
- After this, the 11 timing columns have 0 empty values among completed flights.
- `cancellation_reason` was decoded into `cancellation_reason_desc`: A = Airline/Carrier, B = Weather, C = National Air System, D = Security.

### Inconsistency found: airport code format
- Airline codes: all 5,819,079 flights match `airlines.csv`.
- Airport codes: **486,165 flights have a numeric airport ID (such as 10397) instead of a 3-letter IATA code**, for both origin and destination. This number is exactly the number of flights in October (486,165), so the whole of October uses the numeric format.
- These flights were kept and flagged (`origin_in_lookup`, `dest_in_lookup` = 0). Airport-level and route-level analysis only uses flights with a known code, so **October is not part of the airport and route rankings**. All other analyses (airline, month, weekday, hour, causes) include October.

### Outliers (flagged, not removed)
IQR rule (1.5 × IQR) on completed flights:

| Column | Q1 | Median | Q3 | Lower limit | Upper limit | Flagged |
|---|---|---|---|---|---|---|
| arrival_delay | -13 | -5 | 8 | -44.5 | 39.5 | 512,002 (8.96%) |
| departure_delay | -5 | -2 | 7 | -23 | 25 | 730,519 (12.78%) |
| either | | | | | | 782,689 (13.70%) |

The delay distribution is strongly right-skewed (see section 4), so the IQR rule flags a large share. Long delays are real events, not errors, so they are kept in the data with `is_outlier` flags.

## 3. Feature engineering

| Feature | Definition |
|---|---|
| `flight_date` | date built from year, month, day |
| `is_completed` | 1 if not cancelled and not diverted |
| `sched_dep_hour` | hour of scheduled departure (0–23) |
| `is_weekend` | 1 for Saturday/Sunday |
| `season` | Winter/Spring/Summer/Fall from month |
| `route` | origin-destination pair |
| `distance_band` | Short (<500 mi), Medium (500–1499 mi), Long (1500+ mi) |
| `is_late` | 1 if arrival delay ≥ 15 minutes (completed flights only) |
| `is_departure_late` | 1 if departure delay ≥ 15 minutes (any flight with a recorded departure delay, including diverted flights) |
| `total_cause_delay_min` | sum of the five delay-cause columns |
| `is_outlier_arrival_delay`, `is_outlier_departure_delay`, `is_outlier` | IQR flags |
| `origin_in_lookup`, `dest_in_lookup` | airport code found in airports.csv |
| `cancellation_reason_desc` | decoded reason |

Saved data: 5,819,079 rows × 47 columns, Parquet (rows saved = rows expected).

## 4. Exploratory analysis and interpretation

**Overview.** 5,819,079 flights; 1.54% cancelled; 0.26% diverted; **18.61% of completed flights arrived 15+ minutes late** (class balance for Phase 4: about 81/19); mean arrival delay 4.41 min; median −5 min.

**Statistics.** Departure delay and arrival delay are strongly correlated (0.945). Distance and air time are almost the same measure (0.986). Taxi-out has a weak link with arrival delay (0.227).

### Q1 – Which airlines have the highest late and cancellation rates?
![](figures/01_late_rate_by_airline.png)
Late-arrival rates range from 11.33% (Hawaiian) to 29.71% (Spirit). Spirit and Frontier (26.16%) are clearly worst; Alaska (13.04%), Delta (13.56%) and Hawaiian are best.

![](figures/02_cancel_rate_by_airline.png)
Most airlines cancel under 3% of flights, but American Eagle (MQ) cancels 5.10%, then Atlantic Southeast (EV) at 2.66%. Spirit and Frontier are not the highest in cancellations, so lateness and cancellation are different problems.

### Q2 – Which airports and routes are most affected?
![](figures/03_top_airports_departure_late.png)
Among airports with at least 10,000 flights, the top 15 have 21.0%–24.9% of departures 15+ min late: Chicago Midway 24.94%, Baltimore 24.67%, Chicago O'Hare 24.41%. Chicago and the New York area (Newark, LaGuardia) are over-represented. (October excluded, see section 2.)

Top routes by late-arrival rate (at least 1,000 flights): 31%–34%, with LaGuardia in 5 of the top 15 (LGA-CMH 33.59%, RDU-LGA 33.39%, RIC-LGA 33.05%, LGA-RDU, LGA-GSO), and these routes also have 7%–10% cancellations. October excluded.

### Q3 – When do delays happen (month, weekday, hour)?
![](figures/04_late_rate_by_month.png)
Highest in June (23.48%) and February (23.35%); lowest in September (13.00%) and October (12.44%). February also has the highest cancellation rate (4.78%).

![](figures/05_late_rate_by_weekday.png)
The weekday effect is small: Thursday highest (20.01%), Saturday lowest (15.99%) with the fewest flights (700,545).

![](figures/06_heatmap_weekday_hour.png)
Late rate rises through the day: 7%–9% for 5:00–6:59 departures, up to 26% for 18:00–20:59. The worst cells are Thursday evenings (close to 30%). Cells with fewer than 100 flights are hidden.

### Q4 – What causes delays and cancellations?
![](figures/07_delay_minutes_by_cause.png)
Share of delay minutes: Late Aircraft 39.84%, Airline 32.20%, Air System 22.88%, Weather 4.95%, Security 0.13%. About 40% of delay minutes are knock-on effects from the same aircraft's earlier flight.

![](figures/08_cancellation_reasons.png)
Cancellations (89,884): Weather 54.35%, Airline 28.11%, National Air System 17.52%, Security 22 flights.

![](figures/09_arrival_delay_distribution.png)
Arrival delay is strongly right-skewed: most flights arrive between about 30 minutes early and 10 minutes late, with a long tail. Only 0.20% of flights lie outside the plotted range (−60 to 300 min).

## 5. Answers to the Phase 1 "items to confirm"
- Late-flight share: **18.61%** of completed flights (class imbalance is moderate, no special handling needed for the classification task).
- Airport code consistency: **not consistent**. October uses numeric airport IDs (486,165 flights), handled by flagging.
- Duplicates definition: exact duplicate rows over all 31 columns; **0 found**.

## 6. Notes for the final report
- Delay-cause columns and departure delay are known only after the flight leaves, so they must not be used as predictors in Phase 4.
- The airport/route analysis does not cover October. If needed, the numeric IDs could be mapped to IATA codes with an external mapping table, which is not part of the provided data.
