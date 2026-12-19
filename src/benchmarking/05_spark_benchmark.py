import argparse
import csv
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


INPUT_PATH = (
    "s3a://YOUR_FAERS_INPUT_BUCKET/"
    "processed/faers_ml/features/drug_reaction_quarter"
)

OUTPUT_DIR = "outputs/benchmarking"

parser = argparse.ArgumentParser()

parser.add_argument(
    "--label",
    required=True,
)

args = parser.parse_args()

os.makedirs(OUTPUT_DIR, exist_ok=True)

spark = (
    SparkSession.builder
    .appName(f"faers-benchmark-{args.label}")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

started = time.perf_counter()

df = spark.read.parquet(INPUT_PATH).select(
    "year",
    "quarter",
    "label",
)

result = (
    df.groupBy(
        "year",
        "quarter",
    )
    .agg(
        F.count("*").alias("feature_rows"),
        F.sum("label").alias("reported_pairs"),
        F.sum(
            F.when(
                F.col("label") > 0,
                1,
            ).otherwise(0)
        ).alias("positive_rows"),
        F.avg("label").alias("mean_label"),
        F.max("label").alias("maximum_label"),
    )
    .orderBy(
        "year",
        "quarter",
    )
    .collect()
)

elapsed = time.perf_counter() - started
input_rows = sum(row["feature_rows"] for row in result)
rows_per_second = input_rows / elapsed

result_path = os.path.join(
    OUTPUT_DIR,
    f"{args.label}_aggregation.csv",
)

with open(
    result_path,
    "w",
    newline="",
    encoding="utf-8",
) as handle:
    fieldnames = [
        "year",
        "quarter",
        "feature_rows",
        "reported_pairs",
        "positive_rows",
        "mean_label",
        "maximum_label",
    ]

    writer = csv.DictWriter(
        handle,
        fieldnames=fieldnames,
    )
    writer.writeheader()

    for row in result:
        writer.writerow(row.asDict())

summary = {
    "BENCHMARK_LABEL": args.label,
    "SPARK_VERSION": spark.version,
    "SPARK_MASTER": spark.sparkContext.master,
    "DEFAULT_PARALLELISM": (
        spark.sparkContext.defaultParallelism
    ),
    "INPUT_ROWS": input_rows,
    "OUTPUT_GROUPS": len(result),
    "BENCHMARK_SECONDS": elapsed,
    "ROWS_PER_SECOND": rows_per_second,
}

summary_path = os.path.join(
    OUTPUT_DIR,
    f"{args.label}_summary.txt",
)

with open(
    summary_path,
    "w",
    encoding="utf-8",
) as handle:
    for key, value in summary.items():
        handle.write(f"{key}={value}\n")

for key, value in summary.items():
    print(f"{key}={value}", flush=True)

print("BENCHMARK_COMPLETED", flush=True)

spark.stop()
