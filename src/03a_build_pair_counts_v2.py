#!/usr/bin/env python3
"""Build drug-reaction report counts in restartable report-ID buckets."""

from __future__ import annotations

import argparse
import time

from pyspark.sql import SparkSession, functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--signal-root", required=True)
    parser.add_argument("--buckets", type=int, default=64)
    parser.add_argument("--start-bucket", type=int, default=0)
    parser.add_argument("--end-bucket", type=int, default=63)
    parser.add_argument(
        "--aggregate-all", action=argparse.BooleanOptionalAction, default=True
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName(
        "faers-build-partial-pair-counts"
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    root = args.signal_root.rstrip("/")
    partial_root = f"{root}/pairs/partial_pair_counts"

    try:
        completed = 0
        for bucket in range(args.start_bucket, args.end_bucket + 1):
            started = time.perf_counter()
            print(f"BUCKET_START={bucket}")
            drugs = spark.read.parquet(
                f"{root}/stage/suspect_drug_reports/report_bucket={bucket}"
            ).select("safetyreportid", "drug_name")
            reactions = spark.read.parquet(
                f"{root}/stage/reaction_reports/report_bucket={bucket}"
            ).select("safetyreportid", "reaction_name")
            counts = (
                drugs.join(reactions, "safetyreportid", "inner")
                .groupBy("drug_name", "reaction_name")
                .agg(F.count("*").alias("pair_report_count"))
                .persist()
            )
            stats = counts.agg(
                F.count("*").alias("unique_pairs"),
                F.sum("pair_report_count").alias("occurrences"),
            ).first()
            counts.write.mode("overwrite").parquet(
                f"{partial_root}/report_bucket={bucket}"
            )
            counts.unpersist()
            completed += 1
            seconds = time.perf_counter() - started
            print(
                f"BUCKET_DONE={bucket}|unique_pairs={stats['unique_pairs']}|"
                f"occurrences={stats['occurrences']}|seconds={seconds:.2f}"
            )

        print(f"COMPLETED_BUCKETS={completed}/{args.end_bucket-args.start_bucket+1}")
        if args.aggregate_all:
            all_partials = spark.read.parquet(f"{partial_root}/report_bucket=*")
            combined = all_partials.groupBy("drug_name", "reaction_name").agg(
                F.sum("pair_report_count").cast("long").alias("pair_report_count")
            )
            combined.write.mode("overwrite").parquet(
                f"{root}/pairs/pair_counts_all"
            )
            print("PAIR_AGGREGATION_COMPLETED")
        print("PARTIAL_PAIR_BUILD_COMPLETED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
