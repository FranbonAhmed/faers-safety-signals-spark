#!/usr/bin/env python3
"""Create an exact inventory of the source Parquet data before analysis."""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from faers_schema import s3a


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_full",
        help="Partitioned full-report Parquet root.",
    )
    parser.add_argument("--output", default="outputs/inventory")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("FAERS-00-Inventory").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    root = s3a(args.input).rstrip("/")
    pattern = f"{root}/year=*/quarter=*/*.parquet"
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)

    try:
        df = (
            spark.read.option("basePath", root)
            .parquet(pattern)
            .withColumn("_source_file", F.input_file_name())
        )

        required = {
            "safetyreportid",
            "safetyreportversion",
            "receiptdate",
            "report_json",
            "year",
            "quarter",
        }
        missing = sorted(required - set(df.columns))
        if missing:
            raise RuntimeError(f"Source data is missing required columns: {missing}")

        by_period = (
            df.groupBy("year", "quarter")
            .agg(
                F.count("*").alias("rows"),
                F.countDistinct("safetyreportid").alias("distinct_report_ids"),
                F.countDistinct("_source_file").alias("parquet_files"),
                F.min("receiptdate").alias("min_receiptdate_raw"),
                F.max("receiptdate").alias("max_receiptdate_raw"),
            )
            .orderBy("year", "quarter")
        )

        period_rows = [row.asDict(recursive=True) for row in by_period.collect()]
        total_rows = df.count()
        distinct_ids = df.select("safetyreportid").distinct().count()
        missing_ids = df.filter(
            F.col("safetyreportid").isNull()
            | (F.length(F.trim("safetyreportid")) == 0)
        ).count()
        duplicate_or_version_rows = total_rows - distinct_ids
        min_year, max_year = df.agg(F.min("year"), F.max("year")).first()

        summary = {
            "input": root,
            "total_rows": total_rows,
            "distinct_report_ids": distinct_ids,
            "rows_above_distinct_ids": duplicate_or_version_rows,
            "missing_report_ids": missing_ids,
            "minimum_partition_year": min_year,
            "maximum_partition_year": max_year,
            "periods_found": len(period_rows),
            "important_note": (
                "Rows above distinct IDs can be updated report versions or exact duplicates; "
                "they must not be treated as independent cases."
            ),
        }

        with (output / "inventory_summary.json").open("w", encoding="utf-8") as handle:
            json.dump(summary, handle, indent=2, default=str)

        with (output / "inventory_by_period.csv").open(
            "w", encoding="utf-8", newline=""
        ) as handle:
            columns = [
                "year",
                "quarter",
                "rows",
                "distinct_report_ids",
                "parquet_files",
                "min_receiptdate_raw",
                "max_receiptdate_raw",
            ]
            writer = csv.DictWriter(handle, fieldnames=columns)
            writer.writeheader()
            writer.writerows(period_rows)

        print(json.dumps(summary, indent=2, default=str))
        print(f"Saved inventory to {output.resolve()}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

