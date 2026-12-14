# Phase 4 – Advanced Analytics with Spark MLlib: Predicting Late Arrivals

Notebook: `04_Phase_ML.ipynb` (executed from top to bottom, outputs preserved). Engine: PySpark 3.5.3 on Google Colab (Python 3.13, driver memory 6 GB). Input: the cleaned flights of Phase 2 (`flights_clean_parquet`, 5,819,079 rows, copied to Google Drive). Results: `output/phase4/` (6 CSV files and 10 PNG charts).

## 1. Goal and track

The advanced analytics track of this project is **Machine Learning with Spark MLlib**. The question is Phase 1 question 5: **can we predict, using only information known before departure, whether a flight will arrive 15 or more minutes late?** Three MLlib classifiers are trained and compared: Logistic Regression, Random Forest and Gradient-Boosted Trees (GBT).

## 2. Data and target

- **Rows used:** the 5,714,008 completed flights (flights with an arrival delay). Cancelled and diverted flights are not scored.
- **Target:** `label` = `is_late` (arrival delay of 15 minutes or more). The label agrees with `arrival_delay >= 15` for every row. 1,063,439 flights are late (18.6%), so the classes are imbalanced.
- **Prediction time:** every feature is computed as it would be known **60 minutes before the scheduled departure** (the cutoff). Nothing that happens after the cutoff is used.
- **October airport codes.** In the raw data, October uses numeric airport IDs (Phase 2). The notebook translated 279 numeric IDs back to 3-letter codes by matching the same scheduled flight in other months. Flights with a numeric origin ID fell from 486,165 to 1,552. These remaining flights are grouped as `OTHER`.
- **Time zones.** Scheduled times are on each airport's local clock. The shift between the origin clock and the destination clock was recovered from the timetable (from −6 to +6 hours; 2,934,345 flights have no shift), so that all events are placed on one running clock.

## 3. Features (44 inputs)

| Group | Inputs | Meaning |
|---|---|---|
| Schedule (9) | airline, origin airport group, destination airport group, distance, scheduled time, scheduled arrival hour, weekend flag, day of week, scheduled departure hour | Known from the timetable. Airports outside the 50 most frequent ones in the training months are grouped as `OTHER`. |
| Aircraft chain (9) | has previous leg, gap since the previous leg, previous leg landed, its arrival delay if known, how overdue it is if it has not landed, previous departure delay if known, how overdue its departure is, arrival delay of the leg before that, position in the aircraft's day | What the same aircraft has done earlier. A previous leg counts only if it already happened before the cutoff. |
| Network state (26) | at the origin: departures, average delay and late departures in the last 1, 3 and 6 hours; at the destination: the same for arrivals; cancellation rates at both airports (3 and 6 hours); departures and delay of the same airline at the origin (3 and 6 hours) | The state of the airports before the cutoff. Windows end before the cutoff hour starts. |

Logistic Regression also uses weekday and departure hour as one-hot categories. Missing means and rates (no flight in the window) are set to 0, and the remaining empty numbers are filled with the median. The feature table (5,714,008 rows × 60 columns including identifiers) is written once to Parquet (417 s) so that every model reads plain columns.

## 4. Train, validation and test split

Chronological, so that no model learns from the future:

| Part | Months | Rows | Late share |
|---|---|---|---|
| Train | January–September | 4,299,046 | 19.45% |
| Validation | October | 482,878 | 12.44% |
| Test | November–December | 932,084 | 17.95% |

The test months are used only for scoring. The validation month is used only to choose the decision threshold (section 7). The training set uses **class weights** (on time 0.62, late 2.57) so that the late class is not ignored. No sampling was used to train the three models. The baseline "always on time" gives an accuracy of 0.8205, AUC-ROC 0.5 and AUC-PR 0.1795.

## 5. Leakage audit (before any model is trained)

| Check | Result |
|---|---|
| 1. Blacklist: no post-departure, target or calendar-identifier column among the model inputs | PASS (46 inputs) |
| 2. Chronology: train, validation and test do not overlap in time | PASS (train days 0–272, validation 273–303, test 304–364) |
| 3. Window features recomputed from scratch for 60 random flights × 12 window types | PASS: identical to the stored values, and no event after the cutoff |
| 4. Aircraft-chain features rebuilt independently in pandas for 60 flights (58 with a previous leg), including the clock conversion | PASS: largest difference 0 |
| 5. Training on shuffled labels | PASS: validation AUC-ROC 0.4932, so the features carry no information about the row itself |

## 6. Models and results

| Model | Settings |
|---|---|
| Logistic Regression | L2 regularisation 0.01, 50 iterations, standardised inputs |
| Random Forest | 50 trees, depth 8, `sqrt` features per split, sampling 0.5, `maxBins` 64 |
| Gradient-Boosted Trees | 30 iterations, depth 5, step size 0.1, `maxBins` 64 |

All three are class-weighted and are scored on the same test months (cut at probability 0.5 for the classification metrics):

| Model | AUC-ROC | AUC-PR | Accuracy | Precision (late) | Recall (late) | F1 (late) | Training time |
|---|---|---|---|---|---|---|---|
| Logistic Regression | 0.7842 | 0.5666 | 0.7827 | 0.4285 | 0.6307 | 0.5103 | 303 s |
| Random Forest | 0.7897 | 0.5677 | 0.7777 | 0.4214 | 0.6387 | 0.5078 | 846 s |
| **GBT** | **0.8055** | **0.6170** | **0.7981** | **0.4554** | 0.6355 | **0.5306** | 775 s |

Confusion matrices on the test months (flights): Logistic Regression: 623,990 true on time, 140,751 false alarms, 61,798 missed, 105,545 caught. Random Forest: 617,954 / 146,787 / 60,453 / 106,890. GBT: 637,547 / 127,194 / 60,989 / 106,354.

![Model comparison](figures/model_comparison.png)

![Confusion matrices](figures/confusion_matrices.png)

![ROC and precision-recall curves](figures/roc_pr_curves.png)

**Reading the results.**
- GBT is the best model on every metric except recall, where the three are within one percentage point. Its AUC-PR of 0.617 is about 3.4 times the 0.180 baseline.
- Accuracy (0.78 to 0.80) is **below** the 0.82 of always predicting "on time". The class weights make the models flag many flights as late, so accuracy is not a fair metric for this imbalanced problem. AUC-ROC, AUC-PR, precision and recall are the right ones.
- At the 0.5 cut, about 1 in 2 flights flagged as late really is late (precision 0.46 for GBT), and the models catch about 64% of the late flights.
- Random Forest is the slowest to train (846 s) and is only 0.001 better than Logistic Regression on AUC-PR (0.5677 against 0.5666).

## 7. Threshold and lift (best model, GBT)

The decision threshold is chosen on the **validation month** (the value that maximises F1) and then applied to the test months. It is **0.60**. On a 10% random sample of the test set it gives precision 0.56, recall 0.55 and F1 0.56, and flags 18% of all flights. Raising the threshold buys precision at the cost of recall (for example 0.67 precision and 0.46 recall at 0.70); lowering it catches more late flights but flags many more (0.96 recall at 0.20, with 82% of flights flagged).

![Threshold analysis](figures/threshold_analysis.png)

Flights sorted by predicted probability and cut into 10 equal groups: the highest-risk decile is late **73.1%** of the time (4.08 times the average), the lowest only **3.3%** (0.18 times). The late rate rises steadily with the predicted risk.

![Lift by decile](figures/lift_by_decile.png)

## 8. What drives the predictions

- **GBT importance by group:** aircraft chain 57%, network state 25%, schedule 19%. The five most important features are the previous leg's departure delay (0.23), the gap since the previous leg (0.12), how overdue the previous departure is (0.07), whether the previous leg has landed (0.07) and the destination airport group (0.06).
- **Random Forest:** the same leaders: previous departure delay (0.26), previous leg landed (0.12) and the arrival delay of the leg before (0.08).
- **Logistic Regression:** the largest risk-increasing terms are the cancellation rate at the origin and destination in the last 3 hours (coefficients 1.30 and 0.84), late departures at the origin in the last 3 hours (0.76), and the airlines NK and F9. The largest risk-reducing terms are having no previous leg (−1.62), departing in the early hours (5:00, 3:00, 0:00, 4:00) and the previous leg having landed (−0.89). Coefficients are in the original units of each input, so they are compared mainly between inputs of the same kind.
- **Feature-group ablation.** The same GBT (20 iterations, 25% of the training rows, scored on the test months) with the groups added one after another: schedule only **0.617** AUC-ROC (AUC-PR 0.248), plus aircraft chain **0.778** (0.590), plus network state **0.802** (0.611). The timetable alone predicts poorly. Most of the gain comes from what the same aircraft did earlier, and the state of the airports adds a smaller gain.

![Feature importance (GBT)](figures/final_feature_importance.png)

![Feature groups](figures/feature_group_ablation.png)

![Logistic Regression coefficients](figures/lr_coefficients.png)

![Random Forest importance](figures/rf_feature_importance.png)

These importances show what the models use. They do not prove cause and effect.

## 9. Answer to question 5 and recommendation

Yes. Using only information available 60 minutes before departure, the best model (GBT) separates late from on-time flights with an AUC-ROC of 0.806 and an AUC-PR of 0.617 against a baseline of 0.180, on months it never saw. The most useful information is not in the timetable: it is whether the aircraft's previous flight was late, and how disrupted the airports are. The predicted risk is best used to **rank** flights, for example to give the top-risk flights extra buffer time or to notify passengers earlier, and to refresh the score as the departure approaches, instead of treating the yes/no prediction as certain.

## 10. Limitations

- No weather data. Weather only enters through recent delays and cancellations at the airports.
- The aircraft assigned to a flight and the cancellation status of flights scheduled before the cutoff are assumed to be known 60 minutes before departure. This may not hold in all cases in real operations.
- Only completed flights are scored. The model says nothing about cancelled or diverted flights.
- One year of data. Holidays in the test months (Thanksgiving, Christmas) cannot be learned from the training months.
- Class weights make the probabilities uncalibrated. Use them to rank flights. The late share also differs between the validation month (12.4%) and the test months (18.0%), so a threshold chosen in one period moves in another.
- Hyper-parameters were fixed, not tuned. The models were compared on the test months, and the best one (GBT) is first on every metric, so the same model would be chosen on any of them. Only the decision threshold was chosen on the validation month (October).
- The threshold, curve and lift analyses use a 10% random sample of the test set and are descriptive only.
- The notebook ran on Google Colab with Spark 3.5.3, with the data in Google Drive. The other phases ran on the CentOS virtual machine with Spark 3.1.2, which does not have enough free memory for this notebook.

## 11. Reproducing the results

1. Export the Phase 2 Parquet from HDFS (`hdfs dfs -get /bigdata_project/processed/flights_clean_parquet`) and upload the folder to Google Drive at `My Drive/Big_Data/project/flights_clean_parquet`.
2. Open `notebooks/04_Phase_ML.ipynb` in Google Colab (a standard runtime) and choose Runtime → Restart session and run all. Allow access to Google Drive when asked. Training the three models alone took about 32 minutes in our run (303 + 846 + 775 s), so plan for roughly an hour or more for the whole notebook.
3. The notebook installs `pyspark==3.5.3` itself. The other libraries are listed in `requirements.txt`. Results are written to `Big_Data/project/output/phase4/`, and models to `Big_Data/project/output/models/`.

The random seed is fixed (42). A second full run gave the same metrics to four decimals.

## 12. Files

| File | Content |
|---|---|
| `notebooks/04_Phase_ML.ipynb` | Executed notebook: features, leakage audit, 3 models, comparison, threshold, lift, importance, conclusions, `spark.stop()` |
| `output/phase4/final_model_comparison.csv` | The results table of section 6 |
| `output/phase4/threshold_analysis.csv`, `threshold_validation_sweep.csv` | Threshold sweeps |
| `output/phase4/lift_by_decile.csv` | Lift table |
| `output/phase4/leakage_audit_windows.csv` | Leakage check of the window features |
| `output/phase4/feature_group_ablation.csv` | Ablation results |
| `output/phase4/*.png` (10 charts) | class balance, model comparison, confusion matrices, ROC and precision-recall curves, threshold analysis, lift, GBT importance, Random Forest importance, Logistic Regression coefficients, ablation |
