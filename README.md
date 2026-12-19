# FDA FAERS Safety Signal Analytics at Scale

[![Deploy portfolio website](https://github.com/FranbonAhmed/faers-safety-signals-spark/actions/workflows/pages.yml/badge.svg)](https://github.com/FranbonAhmed/faers-safety-signals-spark/actions/workflows/pages.yml)

**Lead developer and primary analyst:** [Franbon Ahmed Mohammed](https://github.com/FranbonAhmed)  
**Course:** DATS 6450 — Big Data Analysis at Scale, George Washington University  
**Interactive project site:** [franbonahmed.github.io/faers-safety-signals-spark](https://franbonahmed.github.io/faers-safety-signals-spark/)

This portfolio repository documents an end-to-end, large-scale pharmacovigilance project built from the FDA Adverse Event Reporting System (FAERS). I led the complete implementation and final delivery: AWS/EC2 Spark execution, full-data auditing, pipeline recovery, report-version validation, distributed signal computation, forecasting, anomaly detection, benchmarking, visualization, website development, and integration of the final report and presentation.

The work began as a course team project. One teammate contributed data-engineering and exploratory-analysis material, another contributed the original drug-normalization and ROR/PRR analysis, and another assisted with final report editing and presentation delivery. I worked across the full project and completed and reconciled the complete workflow into the reproducible implementation published here. See [CONTRIBUTIONS.md](CONTRIBUTIONS.md).

> **Interpretation:** FAERS signals are hypotheses for expert review. They do not establish causality, incidence, prevalence, or comparative product safety.

## Project question

**Which drug–reaction reporting patterns show disproportionate or unusual behavior, and which apparent spikes may be reporting artifacts that require investigation?**

## What I built

```mermaid
flowchart TD
    A[openFDA FAERS archives] --> B[S3 raw and versioned Parquet]
    B --> C[Latest-report validation]
    C --> D[Drug and reaction normalization]
    D --> E[64-bucket Spark pair aggregation]
    E --> F[ROR and PRR signal screening]
    C --> G[411.6M-row temporal feature table]
    G --> H[Forecasting and anomaly ranking]
    F --> I[Report, website, and review artifacts]
    H --> I
```

- Audited and validated **20.64 million latest-version reports**.
- Processed **76.82 million drug rows** and **61.92 million reaction rows**.
- Evaluated a **411.64 million-row** quarterly forecasting feature table.
- Built a restartable **64-bucket** distributed drug–reaction pair workflow.
- Implemented report-level ROR, 95% confidence intervals, PRR, chi-square, support filters, and zero-cell correction.
- Compared temporal baselines with a gradient-boosted model using validation year 2024 and untouched test year 2025.
- Benchmarked an identical aggregation locally and on a four-core Spark cluster.
- Produced an editable report, presentation, compact result tables, figures, and a self-contained website.

## Verified results

| Result | Value |
|---|---:|
| Latest-version reports | 20,644,682 |
| Drug rows | 76,818,305 |
| Reaction rows | 61,923,534 |
| Forecast feature rows | 411,635,448 |
| Data coverage | 2004-01-01 to 2026-06-30 |
| Distinct drug–reaction combinations | 4,351,736 |
| Pairs evaluated at count ≥ 3 | 2,015,223 |
| Pairs passing both ROR and PRR rules | 944,266 |
| High-support signals at count ≥ 50 | 172,842 |
| Recovered forecast predictions | 445,194 |
| Ranked anomalies | 1,000 |
| Four-core speedup over one local core | 1.827× |

The 2026 data contain Q1 and Q2 only and should not be treated as a complete year.

## Selected findings

1. Drug-name normalization reduced approximate text variants from 142,369 to 95,488.
2. High-support screening examples included oxycodone hydrochloride–drug dependence, adalimumab–drug ineffective, dupilumab–pruritus, and oxycodone hydrochloride–overdose.
3. A rolling-four-quarter baseline achieved the best 2025 test performance among the evaluated models: MAE 10.249 and R² 0.811.
4. Four Spark executor cores reduced the benchmark from 84.148 to 46.058 seconds, a 45.3% wall-clock reduction.
5. Several high-ranked terms represented treatment failure, indication, product-use context, or known effects, demonstrating why statistical ranking must be followed by clinical review.

## Repository map

| Path | Contents |
|---|---|
| [`src/`](src/) | Auditing, validation, EDA, signal detection, forecasting, and benchmarking code |
| [`scripts/`](scripts/) | Reproducible workflow wrappers |
| [`infrastructure/`](infrastructure/) | Spark installation, provisioning, status, and shutdown utilities |
| [`outputs/`](outputs/) | Compact metrics, validation evidence, result tables, and figures |
| [`report/`](report/) | Professional integrated report in editable DOCX and PDF formats |
| [`presentation/`](presentation/) | Editable presentation, PDF export, and speaking guide |
| [`docs/`](docs/) | Data dictionary, project questions, setup guidance, and the GitHub Pages site |
| [`website/`](website/) | Self-contained project website source |

## Key implementation files

| File | Purpose |
|---|---|
| `src/00_audit_latest_v2.py` | Audits final report, drug, and reaction tables |
| `src/00_audit_ml_features.py` | Audits the 411.6M-row temporal feature table |
| `src/02_validate_latest_v2.py` | Validates uniqueness and referential integrity |
| `src/02_prepare_signal_inputs_v2.py` | Normalizes drug names and builds report-level marginals |
| `src/03a_build_pair_counts_v2.py` | Builds restartable pair counts in 64 buckets |
| `src/03b_calculate_ror_prr_v2.py` | Calculates ROR, PRR, confidence intervals, and signal flags |
| `src/07_forecast_and_anomaly_v2.py` | Trains and evaluates temporal models |
| `src/07b_recover_forecast_outputs.py` | Produces compact forecast and anomaly artifacts |
| `src/05_benchmark_aggregation.py` | Runs the identical local/cluster benchmark |

## Environment

- Ubuntu on AWS EC2
- Apache Spark 3.5.9
- Java 21
- Python 3
- Hadoop AWS connector 3.3.4
- One Spark master and two `t3.large` workers
- Four executor cores total; 3 GiB executor memory per worker

## Reproduction outline

The public repository uses placeholders because the original S3 buckets and EC2 cluster were course resources. Supply your own AWS locations:

```bash
git clone https://github.com/FranbonAhmed/faers-safety-signals-spark.git
cd faers-safety-signals-spark

python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt

export ACCOUNT_ID=YOUR_AWS_ACCOUNT_ID
export INPUT_ROOT=s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_latest_v2
export FEATURE_ROOT=s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_ml/features/drug_reaction_quarter
export OUTPUT_ROOT=s3a://YOUR_FAERS_OUTPUT_BUCKET/faers-portfolio/final_v1
export SPARK_MASTER=spark://MASTER_PRIVATE_IP:7077

bash scripts/run_final_validation.sh
bash scripts/run_final_analysis.sh
```

The full FDA archive and multi-gigabyte Parquet products are intentionally excluded. Compact evidence and final deliverables are included.

## Deliverables

- [Professional integrated report (PDF)](report/FAERS_Final_Project_Report_Portfolio_Edition.pdf)
- [Professional integrated report (editable DOCX)](report/FAERS_Final_Project_Report_Portfolio_Edition.docx)
- [Editable presentation](presentation/FAERS_Final_Presentation_Portfolio_Edition.pptx)
- [Presentation speaking guide](presentation/FAERS_Presentation_Speaking_Guide.pdf)
- [Interactive project website](https://franbonahmed.github.io/faers-safety-signals-spark/)

## Responsible use and limitations

FAERS is a spontaneous reporting system. The records are incomplete and may be affected by underreporting, duplicate or updated submissions, publicity, litigation, stimulated reporting, market size, time on market, confounding by indication, and reporting programs. The public data contain no reliable exposure denominator. The analysis is therefore a prioritization workflow for pharmacovigilance review.

## Team acknowledgment

This work originated as a GWU DATS 6450 course team project. The portfolio repository is maintained by Franbon Ahmed Mohammed and documents the end-to-end implementation he completed and finalized. Course teammates are credited by contribution area without publishing their names. See [CONTRIBUTIONS.md](CONTRIBUTIONS.md).

## Data sources

- [openFDA drug adverse-event API](https://open.fda.gov/apis/drug/event/)
- [openFDA bulk drug-event downloads](https://open.fda.gov/apis/drug/event/download/)
- [FDA FAERS database overview](https://www.fda.gov/drugs/drug-approvals-and-databases/fda-adverse-event-reporting-system-faers-database)
