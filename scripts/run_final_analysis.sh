#!/usr/bin/env bash
set -euo pipefail

# Reproducible final-analysis run order.  Set ACCOUNT_ID and SPARK_MASTER first.
: "${ACCOUNT_ID:?Set ACCOUNT_ID to the AWS account that owns the output bucket}"
: "${SPARK_MASTER:?Set SPARK_MASTER, for example spark://MASTER_PRIVATE_IP:7077}"

INPUT_ROOT="${INPUT_ROOT:-s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_latest_v2}"
FEATURE_ROOT="${FEATURE_ROOT:-s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_ml/features/drug_reaction_quarter}"
OUTPUT_ROOT="${OUTPUT_ROOT:-s3a://faers-output-${ACCOUNT_ID}/faers-portfolio/final_v1}"
COMMON=(--master "$SPARK_MASTER" --driver-memory 3g --executor-memory 3g --executor-cores 2 --conf spark.cores.max=4 --conf spark.sql.shuffle.partitions=200 --conf spark.sql.adaptive.enabled=true)

mkdir -p outputs/logs outputs/project_audit outputs/statistical_analysis outputs/benchmarking

spark-submit "${COMMON[@]}" src/02_validate_latest_v2.py \
  --input-root "$INPUT_ROOT" \
  --report outputs/project_audit/latest_v2_validation.json \
  2>&1 | tee outputs/logs/02_validate_latest_v2.log

spark-submit "${COMMON[@]}" src/02_prepare_signal_inputs_v2.py \
  --input-root "$INPUT_ROOT" \
  --output-root "$OUTPUT_ROOT/signals" \
  2>&1 | tee outputs/logs/02_prepare_signal_inputs_v2.log

spark-submit "${COMMON[@]}" src/03a_build_pair_counts_v2.py \
  --signal-root "$OUTPUT_ROOT/signals" \
  --buckets 64 --start-bucket 0 --end-bucket 63 \
  2>&1 | tee outputs/logs/03a_build_pair_counts_v2.log

spark-submit "${COMMON[@]}" src/03b_calculate_ror_prr_v2.py \
  --signal-root "$OUTPUT_ROOT/signals" \
  --total-reports 20644682 \
  --local-output outputs/statistical_analysis \
  2>&1 | tee outputs/logs/03b_calculate_ror_prr_v2.log

echo "Signal pipeline complete. Forecast artifacts and benchmark evidence are already retained under outputs/."
