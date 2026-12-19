# FDA FAERS Safety Signal Analytics at Scale

**Franbon Ahmed Mohammed** — lead developer and primary analyst  
**M.S. Business Analytics portfolio project, George Washington University**  
[Interactive website](https://franbonahmed.github.io/faers-safety-signals-spark/) · [Presentation (PDF)](presentation/FAERS_Safety_Signal_Analytics_Franbon_Ahmed_Mohammed.pdf) · [Editable presentation (PPTX)](presentation/FAERS_Safety_Signal_Analytics_Franbon_Ahmed_Mohammed.pptx)

This repository presents an end-to-end pharmacovigilance analytics project built from the FDA Adverse Event Reporting System (FAERS). I led and completed the implementation across AWS and Apache Spark: data auditing, latest-report validation, normalization, distributed drug–reaction aggregation, ROR/PRR screening, forecasting, anomaly detection, benchmarking, visualization, and the public website.

> FAERS signals are hypotheses for expert review. They do not establish causality, incidence, prevalence, or comparative product safety.

## Project question

**Which drug–reaction reporting patterns show disproportionate or unusual behavior, and which apparent spikes may be reporting artifacts that require investigation?**

## System workflow

```mermaid
flowchart TD
    A[openFDA FAERS archives] --> B[S3 raw and versioned Parquet]
    B --> C[Latest-report validation]
    C --> D[Drug and reaction normalization]
    D --> E[64-bucket Spark pair aggregation]
    E --> F[ROR and PRR screening]
    C --> G[411.6M-row temporal feature table]
    G --> H[Forecasting and anomaly ranking]
    F --> I[Figures, presentation, and website]
    H --> I
```

## Scale and verified results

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

The 2026 data include Q1 and Q2 only and should not be interpreted as a complete year.

## Selected findings

- Drug-name normalization reduced approximate text variants from 142,369 to 95,488.
- High-support screening examples included oxycodone hydrochloride–drug dependence, adalimumab–drug ineffective, dupilumab–pruritus, and oxycodone hydrochloride–overdose.
- A rolling-four-quarter baseline produced the strongest 2025 retrospective test performance among the evaluated models: MAE 10.249 and R² 0.811.
- Four Spark executor cores reduced the benchmark from 84.148 to 46.058 seconds, a 45.3% wall-clock reduction.
- Several highly ranked terms represented treatment failure, indication, product-use context, or known effects. Statistical ranking therefore requires clinical and reporting-context review.

## Repository structure

| Path | Contents |
|---|---|
| [`src/`](src/) | Auditing, validation, EDA, signal detection, forecasting, and benchmarking code |
| [`scripts/`](scripts/) | Reproducible workflow wrappers |
| [`infrastructure/`](infrastructure/) | Spark installation, provisioning, health, and shutdown utilities |
| [`outputs/`](outputs/) | Compact metrics, validated result tables, and final figures |
| [`presentation/`](presentation/) | One final presentation in editable PPTX and matching PDF formats |
| [`docs/`](docs/) | GitHub Pages site, data dictionary, and final analytical questions |
| [`website/`](website/) | Self-contained website source |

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

## Technology

- Apache Spark 3.5.9 on AWS EC2
- Amazon S3 and Hadoop AWS connector 3.3.4
- Python 3 and Java 21
- One Spark master and two `t3.large` workers
- Four executor cores total with 3 GiB executor memory per worker

## Reproduce the analysis

The original S3 buckets and EC2 cluster were temporary course resources. Supply your own AWS locations:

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

The full FDA archive and large Parquet products are excluded from GitHub. The repository includes compact metrics, representative outputs, figures, and the complete analysis code.

## Responsible use and limitations

FAERS is a spontaneous reporting system. Records may be affected by underreporting, duplicate or updated submissions, publicity, litigation, stimulated reporting, market size, time on market, confounding by indication, and reporting programs. The public data do not provide a reliable exposure denominator, so this workflow prioritizes associations for pharmacovigilance review rather than estimating incidence or proving causation.

This portfolio edition is maintained by Franbon Ahmed Mohammed. The original academic project benefited from classroom collaboration, review, and presentation feedback.

## Data sources

- [openFDA drug adverse-event API](https://open.fda.gov/apis/drug/event/)
- [openFDA bulk drug-event downloads](https://open.fda.gov/apis/drug/event/download/)
- [FDA FAERS database overview](https://www.fda.gov/drugs/drug-approvals-and-databases/fda-adverse-event-reporting-system-faers-database)
