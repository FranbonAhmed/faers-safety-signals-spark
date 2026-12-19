#!/usr/bin/env bash
set -euo pipefail

: "${SPARK_MASTER:?Set SPARK_MASTER, for example spark://MASTER_PRIVATE_IP:7077}"

INPUT_ROOT="${INPUT_ROOT:-s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_latest_v2}"

mkdir -p outputs/logs outputs/project_audit

spark-submit \
  --master "$SPARK_MASTER" \
  --driver-memory 3g \
  --executor-memory 3g \
  --executor-cores 2 \
  --conf spark.cores.max=4 \
  --conf spark.driver.maxResultSize=1g \
  --conf spark.sql.shuffle.partitions=200 \
  --conf spark.default.parallelism=200 \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.network.timeout=800s \
  --conf spark.executor.heartbeatInterval=60s \
  --conf spark.shuffle.io.maxRetries=10 \
  src/02_validate_latest_v2.py \
  --input-root "$INPUT_ROOT" \
  --report outputs/project_audit/latest_v2_validation.json

python3 - <<'PY'
import json
from pathlib import Path

path = Path("outputs/project_audit/latest_v2_validation.json")
result = json.loads(path.read_text())
if result.get("status") != "PASS":
    raise SystemExit("Final validation did not pass")
print("FINAL_REFERENTIAL_VALIDATION_PASS")
print(path)
PY

