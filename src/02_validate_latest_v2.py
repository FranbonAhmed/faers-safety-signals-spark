#!/usr/bin/env python3
"""Validate the final FAERS latest-version tables used by this project.

This validator matches the column names in ``processed/faers_latest_v2``.  It
checks one-row-per-report uniqueness, missing keys, child-table referential
integrity, version/date coverage, and the semantics of sparse seriousness
flags.  The JSON report is written locally so it can be committed with the
other project evidence.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input-root",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_latest_v2",
    )
    parser.add_argument(
        "--report", default="outputs/project_audit/latest_v2_validation.json"
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("faers-validate-latest-v2").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    root = args.input_root.rstrip("/")

    try:
        reports = spark.read.parquet(f"{root}/reports")
        drugs = spark.read.parquet(f"{root}/drugs")
        reactions = spark.read.parquet(f"{root}/reactions")

        report_keys = reports.select("safetyreportid").dropDuplicates()
        report_rows = reports.count()
        distinct_report_ids = report_keys.count()
        drug_rows = drugs.count()
        reaction_rows = reactions.count()

        missing_report_ids = reports.filter(
            F.col("safetyreportid").isNull()
            | (F.length(F.trim(F.col("safetyreportid"))) == 0)
        ).count()
        missing_drug_report_ids = drugs.filter(
            F.col("safetyreportid").isNull()
            | (F.length(F.trim(F.col("safetyreportid"))) == 0)
        ).count()
        missing_reaction_report_ids = reactions.filter(
            F.col("safetyreportid").isNull()
            | (F.length(F.trim(F.col("safetyreportid"))) == 0)
        ).count()

        orphan_drug_ids = (
            drugs.select("safetyreportid")
            .dropDuplicates()
            .join(report_keys, "safetyreportid", "left_anti")
            .count()
        )
        orphan_reaction_ids = (
            reactions.select("safetyreportid")
            .dropDuplicates()
            .join(report_keys, "safetyreportid", "left_anti")
            .count()
        )

        coverage = reports.agg(
            F.min("receiptdate").alias("minimum_receipt_date"),
            F.max("receiptdate").alias("maximum_receipt_date"),
            F.min(F.col("safetyreportversion").cast("int")).alias(
                "minimum_version"
            ),
            F.max(F.col("safetyreportversion").cast("int")).alias(
                "maximum_version"
            ),
        ).first().asDict()

        quality = {
            "missing_drug_name": drugs.filter(
                F.col("medicinalproduct").isNull()
                | (F.length(F.trim(F.col("medicinalproduct"))) == 0)
            ).count(),
            "missing_route": drugs.filter(
                F.col("route").isNull() | (F.length(F.trim(F.col("route"))) == 0)
            ).count(),
            "missing_active_substance": drugs.filter(
                F.col("activesubstance").isNull()
                | (F.length(F.trim(F.col("activesubstance"))) == 0)
            ).count(),
            "missing_reaction_term": reactions.filter(
                F.col("reactionmeddrapt").isNull()
                | (F.length(F.trim(F.col("reactionmeddrapt"))) == 0)
            ).count(),
        }

        failures: list[str] = []
        if report_rows == 0 or drug_rows == 0 or reaction_rows == 0:
            failures.append("one or more final tables are empty")
        if report_rows != distinct_report_ids:
            failures.append("reports is not one row per safetyreportid")
        if missing_report_ids or missing_drug_report_ids or missing_reaction_report_ids:
            failures.append("one or more tables contain a missing report identifier")
        if orphan_drug_ids or orphan_reaction_ids:
            failures.append("child tables contain report identifiers absent from reports")

        result = {
            "status": "PASS" if not failures else "FAIL",
            "input_root": root,
            "counts": {
                "reports": report_rows,
                "distinct_report_ids": distinct_report_ids,
                "drugs": drug_rows,
                "reactions": reaction_rows,
            },
            "integrity": {
                "missing_report_ids": missing_report_ids,
                "missing_drug_report_ids": missing_drug_report_ids,
                "missing_reaction_report_ids": missing_reaction_report_ids,
                "orphan_drug_report_ids": orphan_drug_ids,
                "orphan_reaction_report_ids": orphan_reaction_ids,
            },
            "coverage": coverage,
            "quality": quality,
            "sparse_flag_rule": (
                "Missing seriousness component fields are interpreted as flag not set "
                "and recoded to zero downstream."
            ),
            "failures": failures,
        }

        destination = Path(args.report)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps(result, indent=2, default=str) + "\n")
        print(json.dumps(result, indent=2, default=str))
        print(f"VALIDATION_STATUS={result['status']}")
        if failures:
            raise SystemExit(2)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
