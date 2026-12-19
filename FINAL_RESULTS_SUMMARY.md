# FAERS Portfolio Final Results Summary

## Project

Large-Scale Analysis of Drug Adverse Event Reporting Patterns and
Safety Signals Using FDA FAERS Data

## Data foundation

- Coverage: January 2004 through June 2026
- Unique latest-version reports: 20,644,682
- Drug rows: 76,818,305
- Reaction rows: 61,923,534
- Forecast feature rows: 411,635,448
- Final report table has one latest version per safetyreportid.
- The 2026 data contains Q1 and Q2 only.

## Data-quality corrections

- Route values are populated for 48,290,415 drug rows.
- Missing route values: 28,527,890, or 37.14%.
- Missing active substance: 16,040,862, or 20.88%.
- Missing drug name: 35 rows.
- Missing reaction term: 102 rows.
- Missing seriousness-component flags were interpreted as no and recoded to 0.
- Route values were retained as source codes for later mapping.

## Drug-name text normalization

- Suspect-drug report rows: 30,309,396
- Active-substance names used: 24,404,528 rows
- Medicinal-product fallback used: 5,904,868 rows
- Approximate raw drug names: 142,369
- Approximate normalized drug names: 95,488
- Final distinct normalized drug names: 92,723
- The procedure used active substance first, product fallback, uppercasing,
  dosage removal, dosage-form removal, punctuation standardization, whitespace
  normalization, and report-level deduplication.

## Disproportionality signal detection

- Total drug-reaction combinations: 4,351,736
- Pairs with at least three reports: 2,015,223
- Invalid contingency tables: 0
- Continuity-corrected tables: 4
- ROR signals: 1,018,537
- PRR signals: 948,090
- Signals passing both criteria: 944,266
- High-confidence combined signals with at least 50 reports: 172,842
- Approximate evaluated drugs: 5,727
- Approximate evaluated reactions: 9,223

Signal rules:

- ROR signal: at least 3 reports and lower 95% ROR confidence bound above 1.
- PRR signal: at least 3 reports, PRR at least 2, and chi-square at least 4.
- High-confidence signal: passes both rules and has at least 50 reports.

Examples with high report support include:

- Oxycodone hydrochloride and drug dependence
- Adalimumab and drug ineffective
- Etanercept and drug ineffective
- Dupilumab and pruritus
- Methotrexate and drug ineffective
- Oxycodone hydrochloride and overdose

These are screening associations. They do not by themselves establish causality.

## Forecasting and anomaly detection

The modeling population required at least 12 historical quarters and
250 previous reports.

- Recovered validation and test predictions: 445,194
- Ranked anomalies: 1,000

2024 validation:

- GBT: MAE 12.351, RMSE 44.461, R² 0.604
- Lag-one baseline: MAE 9.490, RMSE 45.093, R² 0.592
- Seasonal baseline: MAE 31.543, RMSE 78.454, R² -0.234
- Rolling-four baseline: MAE 13.373, RMSE 43.909, R² 0.613

2025 test:

- GBT: MAE 11.946, RMSE 42.311, R² 0.594
- Lag-one baseline: MAE 12.634, RMSE 33.206, R² 0.750
- Seasonal baseline: MAE 29.473, RMSE 70.323, R² -0.122
- Rolling-four baseline: MAE 10.249, RMSE 28.875, R² 0.811

The lag-one model was selected using 2024 validation MAE. The rolling-four
baseline produced the strongest retrospective 2025 test performance. The
complex GBT model did not consistently outperform simple temporal baselines.

## Spark benchmark

The benchmark aggregated 411,635,448 forecasting rows.

- Local one-core runtime: 84.148 seconds
- Four-core cluster runtime: 46.058 seconds
- Speedup: 1.827 times
- Parallel efficiency: 0.457
- Runtime reduction: approximately 45.3%

## Interpretation

Large reporting increases can reflect true safety concerns, treatment
failure, indication, market growth, litigation, media attention, stimulated
reporting, or changes in reporting practices. ROR, PRR, and anomaly scores
prioritize associations for clinical review but do not estimate incidence
or prove that a drug caused an event.

## Principal limitations

- FAERS is a spontaneous reporting system.
- Exposure denominators are unavailable.
- Underreporting and stimulated reporting are expected.
- Indication and channeling bias can create strong associations.
- Report quality varies.
- Drug-name normalization is deterministic rather than a validated clinical
  terminology mapping.
- The 2026 data is incomplete.
