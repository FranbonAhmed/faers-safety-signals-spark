#!/usr/bin/env python3
"""Validate canonical FAERS tables and fail when key integrity checks fail."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from faers_schema import s3a


def path_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return bool(filesystem.exists(hadoop_path))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_analytics_v1",
    )
    parser.add_argument("--report", default="outputs/validation_report.json")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("FAERS-02-Validate").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    root = s3a(args.input).rstrip("/")

    try:
        reports = spark.read.parquet(f"{root}/reports")
        version_summary = spark.read.parquet(f"{root}/report_version_summary")
        drugs = spark.read.parquet(f"{root}/drugs")
        reactions = spark.read.parquet(f"{root}/reactions")

        report_rows = reports.count()
        report_ids = reports.select("report_id").distinct().count()
        drug_rows = drugs.count()
        reaction_rows = reactions.count()
        version_summary_rows = version_summary.count()

        duplicate_latest_reports = report_rows - report_ids
        orphan_drugs = drugs.join(
            reports.select("report_id"), "report_id", "left_anti"
        ).count()
        orphan_reactions = reactions.join(
            reports.select("report_id"), "report_id", "left_anti"
        ).count()
        missing_report_ids = reports.filter(
            F.col("report_id").isNull() | (F.length(F.trim("report_id")) == 0)
        ).count()
        invalid_age_rows = reports.filter(
            F.col("age_years").isNotNull()
            & ((F.col("age_years") < 0) | (F.col("age_years") > 120))
        ).count()
        min_date, max_date, min_year, max_year = reports.agg(
            F.min("event_date"),
            F.max("event_date"),
            F.min("receipt_year"),
            F.max("receipt_year"),
        ).first()
        null_rates = reports.agg(
            F.avg(F.col("age_years").isNull().cast("double")).alias(
                "age_missing_rate"
            ),
            F.avg((F.col("patient_sex") == "Unknown").cast("double")).alias(
                "sex_unknown_rate"
            ),
            F.avg(F.col("serious_label").isNull().cast("double")).alias(
                "serious_missing_rate"
            ),
        ).first().asDict()

        pair_path = f"{root}/suspect_drug_reaction_pairs"
        pair_rows = None
        duplicate_pair_rows = None
        if path_exists(spark, pair_path):
            pairs = spark.read.parquet(pair_path)
            pair_rows = pairs.count()
            unique_pairs = pairs.select(
                "report_id", "drug_name", "reaction_term"
            ).distinct().count()
            duplicate_pair_rows = pair_rows - unique_pairs

        result = {
            "input": root,
            "counts": {
                "reports_latest": report_rows,
                "report_version_summary": version_summary_rows,
                "drugs": drug_rows,
                "reactions": reaction_rows,
                "suspect_drug_reaction_pairs": pair_rows,
            },
            "integrity": {
                "duplicate_latest_report_rows": duplicate_latest_reports,
                "missing_report_ids": missing_report_ids,
                "orphan_drug_rows": orphan_drugs,
                "orphan_reaction_rows": orphan_reactions,
                "duplicate_pair_rows": duplicate_pair_rows,
                "invalid_age_rows": invalid_age_rows,
            },
            "coverage": {
                "minimum_event_date": str(min_date) if min_date else None,
                "maximum_event_date": str(max_date) if max_date else None,
                "minimum_year": min_year,
                "maximum_year": max_year,
            },
            "missingness": null_rates,
        }

        failures = []
        if report_rows == 0 or drug_rows == 0 or reaction_rows == 0:
            failures.append("one or more canonical tables are empty")
        if duplicate_latest_reports:
            failures.append("reports table is not one row per report_id")
        if version_summary_rows != report_rows:
            failures.append("version summary and latest reports have different report counts")
        if missing_report_ids:
            failures.append("reports table contains missing report IDs")
        if orphan_drugs or orphan_reactions:
            failures.append("child tables contain orphan report IDs")
        if duplicate_pair_rows:
            failures.append("pair table contains duplicate report/drug/reaction rows")
        if invalid_age_rows:
            failures.append("age conversion retained implausible ages")

        result["status"] = "PASS" if not failures else "FAIL"
        result["failures"] = failures

        report_path = Path(args.report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        with report_path.open("w", encoding="utf-8") as handle:
            json.dump(result, handle, indent=2, default=str)

        print(json.dumps(result, indent=2, default=str))
        if failures:
            raise SystemExit(2)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

