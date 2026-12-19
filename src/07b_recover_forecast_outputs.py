import csv
import math
import os
import re

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE = (
    "s3a://YOUR_FAERS_OUTPUT_BUCKET/"
    "faers-portfolio/final_v1/forecast"
)

PREDICTIONS_PATH = BASE + "/predictions_2024_2025"
ANOMALIES_PATH = BASE + "/top_anomalies"

LOG_PATH = "outputs/logs/07_forecast_and_anomaly_v2.log"
LOCAL_OUTPUT = "outputs/ml"

os.makedirs(LOCAL_OUTPUT, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("recover-faers-forecast-results")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

predictions = spark.read.parquet(PREDICTIONS_PATH)
anomalies = spark.read.parquet(ANOMALIES_PATH)

prediction_columns = {
    "GBT_LOG": "prediction_count",
    "LAG1": "baseline_lag1",
    "SEASONAL": "baseline_seasonal",
    "ROLLING4": "baseline_rolling4",
}


def calculate_metrics(dataset, split_name):
    expressions = [
        F.count("*").alias("n"),
        F.sum(F.col("label").cast("double")).alias("sum_y"),
        F.sum(
            F.pow(F.col("label").cast("double"), 2)
        ).alias("sum_y2"),
    ]

    for model_name, prediction_column in prediction_columns.items():
        error = (
            F.col("label").cast("double")
            - F.col(prediction_column)
        )

        expressions.extend([
            F.avg(F.abs(error)).alias(f"{model_name}_mae"),
            F.sum(F.pow(error, 2)).alias(f"{model_name}_sse"),
        ])

    result = dataset.agg(*expressions).first().asDict()

    n = int(result["n"])
    sum_y = float(result["sum_y"])
    sum_y2 = float(result["sum_y2"])
    sst = sum_y2 - ((sum_y * sum_y) / n)

    rows = []

    for model_name in prediction_columns:
        mae = float(result[f"{model_name}_mae"])
        sse = float(result[f"{model_name}_sse"])
        rmse = math.sqrt(sse / n)
        r2 = 1.0 - (sse / sst) if sst > 0 else float("nan")

        rows.append({
            "split": split_name,
            "model": model_name,
            "n": n,
            "mae": mae,
            "rmse": rmse,
            "r2": r2,
        })

    return rows


metrics = []

metrics.extend(
    calculate_metrics(
        predictions.filter(F.col("year") == 2024),
        "validation_2024",
    )
)

metrics.extend(
    calculate_metrics(
        predictions.filter(F.col("year") == 2025),
        "test_2025",
    )
)

with open(LOG_PATH, "r", encoding="utf-8") as handle:
    log_text = handle.read()

chosen_match = re.search(
    r"^CHOSEN_MODEL=(.+)$",
    log_text,
    flags=re.MULTILINE,
)

chosen_model = (
    chosen_match.group(1).strip()
    if chosen_match
    else "UNKNOWN"
)

metric_fields = [
    "split",
    "model",
    "n",
    "mae",
    "rmse",
    "r2",
]

metrics_path = os.path.join(
    LOCAL_OUTPUT,
    "forecast_metrics.csv",
)

with open(
    metrics_path,
    "w",
    newline="",
    encoding="utf-8",
) as handle:
    writer = csv.DictWriter(
        handle,
        fieldnames=metric_fields,
    )
    writer.writeheader()
    writer.writerows(metrics)

anomaly_rows = (
    anomalies
    .orderBy("year", "anomaly_rank")
    .collect()
)

anomaly_path = os.path.join(
    LOCAL_OUTPUT,
    "forecast_anomalies_top500_by_year.csv",
)

if anomaly_rows:
    anomaly_fields = list(
        anomaly_rows[0].asDict().keys()
    )

    with open(
        anomaly_path,
        "w",
        newline="",
        encoding="utf-8",
    ) as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=anomaly_fields,
        )
        writer.writeheader()

        for row in anomaly_rows:
            writer.writerow(row.asDict())

summary_path = os.path.join(
    LOCAL_OUTPUT,
    "forecast_run_summary.txt",
)

with open(
    summary_path,
    "w",
    encoding="utf-8",
) as handle:
    handle.write(
        f"CHOSEN_MODEL={chosen_model}\n"
    )
    handle.write(
        f"RECOVERED_PREDICTION_ROWS={predictions.count()}\n"
    )
    handle.write(
        f"RECOVERED_ANOMALY_ROWS={len(anomaly_rows)}\n"
    )

    for row in metrics:
        line = (
            "METRIC|"
            f"split={row['split']}|"
            f"model={row['model']}|"
            f"n={row['n']}|"
            f"mae={row['mae']:.6f}|"
            f"rmse={row['rmse']:.6f}|"
            f"r2={row['r2']:.6f}"
        )

        handle.write(line + "\n")
        print(line)

print(f"CHOSEN_MODEL={chosen_model}")
print(f"RECOVERED_ANOMALY_ROWS={len(anomaly_rows)}")
print(f"LOCAL_METRICS={metrics_path}")
print(f"LOCAL_ANOMALIES={anomaly_path}")
print(f"LOCAL_SUMMARY={summary_path}")
print("FORECAST_RECOVERY_COMPLETED")

spark.stop()
