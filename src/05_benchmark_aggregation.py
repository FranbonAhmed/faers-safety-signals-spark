#!/usr/bin/env python3
"""Benchmark the same full-table quarterly aggregation under two Spark modes."""

from __future__ import annotations

import argparse
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        default=(
            "s3a://YOUR_FAERS_INPUT_BUCKET/processed/"
            "faers_ml/features/drug_reaction_quarter"
        ),
    )
    parser.add_argument("--label", required=True)
    parser.add_argument("--output", default="outputs/benchmarking")
    args = parser.parse_args()

    spark = SparkSession.builder.appName(
        f"faers-benchmark-{args.label}"
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    started = time.perf_counter()
    try:
        df = spark.read.parquet(args.input).select("period", "label")
        input_rows = df.count()
        aggregate = (
            df.groupBy("period")
            .agg(
                F.sum("label").alias("reports"),
                F.count("*").alias("feature_rows"),
            )
            .orderBy("period")
        )
        rows = aggregate.collect()
        seconds = time.perf_counter() - started
        destination = Path(args.output)
        destination.mkdir(parents=True, exist_ok=True)
        csv_path = destination / f"{args.label}_aggregation.csv"
        with csv_path.open("w", encoding="utf-8") as handle:
            handle.write("period,reports,feature_rows\n")
            for row in rows:
                handle.write(f"{row['period']},{row['reports']},{row['feature_rows']}\n")
        summary = (
            f"LABEL={args.label}\nINPUT_ROWS={input_rows}\nOUTPUT_GROUPS={len(rows)}\n"
            f"SECONDS={seconds:.3f}\n"
        )
        (destination / f"{args.label}_summary.txt").write_text(summary)
        print(summary, end="")
        print("BENCHMARK_COMPLETED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
