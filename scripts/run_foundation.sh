#!/usr/bin/env bash
set -euo pipefail

: "${SPARK_MASTER:?Set SPARK_MASTER to yarn or spark://MASTER_PRIVATE_DNS:7077}"

INPUT_PATH="${INPUT_PATH:-s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_full}"
ANALYTICS_PATH="${ANALYTICS_PATH:-s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_analytics_v1}"
EDA_PATH="${EDA_PATH:-s3a://YOUR_FAERS_INPUT_BUCKET/results/eda_v1}"

spark-submit --master "$SPARK_MASTER" src/00_inventory_raw.py \
  --input "$INPUT_PATH" \
  --output outputs/inventory

if [[ "${CONTINUE_AFTER_INVENTORY:-no}" != "yes" ]]; then
  echo "Inventory complete. Review outputs/inventory before continuing."
  echo "Then rerun with: CONTINUE_AFTER_INVENTORY=yes bash scripts/run_foundation.sh"
  exit 0
fi

spark-submit --master "$SPARK_MASTER" src/01_build_canonical_tables.py \
  --input "$INPUT_PATH" \
  --output "$ANALYTICS_PATH" \
  --write-pairs

spark-submit --master "$SPARK_MASTER" src/02_validate_canonical.py \
  --input "$ANALYTICS_PATH" \
  --report outputs/validation_report.json

spark-submit --master "$SPARK_MASTER" src/03_run_eda.py \
  --input "$ANALYTICS_PATH" \
  --output "$EDA_PATH"

echo "Foundation complete. Review inventory and validation before running ML scripts."

