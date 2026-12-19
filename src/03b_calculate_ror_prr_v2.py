#!/usr/bin/env python3
"""Calculate report-level ROR, PRR, confidence intervals and signal flags."""

from __future__ import annotations

import argparse
import csv
import math
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def write_rows(path: Path, rows: list, columns: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        for row in rows:
            writer.writerow(row.asDict(recursive=True))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--signal-root", required=True)
    parser.add_argument("--total-reports", type=int, required=True)
    parser.add_argument("--minimum-pair-reports", type=int, default=3)
    parser.add_argument("--high-confidence-count", type=int, default=50)
    parser.add_argument(
        "--local-output", default="outputs/statistical_analysis"
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName(
        "faers-ror-prr-signal-detection"
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    root = args.signal_root.rstrip("/")

    try:
        pairs = spark.read.parquet(f"{root}/pairs/pair_counts_all")
        drugs = spark.read.parquet(f"{root}/marginals/drug_totals")
        reactions = spark.read.parquet(f"{root}/marginals/reaction_totals")

        base = (
            pairs.filter(F.col("pair_report_count") >= args.minimum_pair_reports)
            .join(drugs, "drug_name")
            .join(reactions, "reaction_name")
            .withColumn("a", F.col("pair_report_count").cast("double"))
            .withColumn("b", F.col("drug_report_count") - F.col("a"))
            .withColumn("c", F.col("reaction_report_count") - F.col("a"))
            .withColumn(
                "d",
                F.lit(float(args.total_reports))
                - F.col("a")
                - F.col("b")
                - F.col("c"),
            )
        )
        valid = base.filter(
            (F.col("a") >= 0)
            & (F.col("b") >= 0)
            & (F.col("c") >= 0)
            & (F.col("d") >= 0)
        )
        corrected = valid.withColumn(
            "continuity_corrected",
            (F.col("a") == 0)
            | (F.col("b") == 0)
            | (F.col("c") == 0)
            | (F.col("d") == 0),
        )
        for cell in ("a", "b", "c", "d"):
            corrected = corrected.withColumn(
                f"{cell}_cc",
                F.when(F.col("continuity_corrected"), F.col(cell) + 0.5).otherwise(
                    F.col(cell)
                ),
            )

        scored = (
            corrected.withColumn(
                "ror",
                (F.col("a_cc") * F.col("d_cc"))
                / (F.col("b_cc") * F.col("c_cc")),
            )
            .withColumn(
                "ror_se",
                F.sqrt(
                    1 / F.col("a_cc")
                    + 1 / F.col("b_cc")
                    + 1 / F.col("c_cc")
                    + 1 / F.col("d_cc")
                ),
            )
            .withColumn("ror_lower_95", F.exp(F.log("ror") - 1.96 * F.col("ror_se")))
            .withColumn("ror_upper_95", F.exp(F.log("ror") + 1.96 * F.col("ror_se")))
            .withColumn(
                "prr",
                (F.col("a_cc") / (F.col("a_cc") + F.col("b_cc")))
                / (F.col("c_cc") / (F.col("c_cc") + F.col("d_cc"))),
            )
            .withColumn(
                "chi_square",
                F.lit(float(args.total_reports))
                * F.pow(F.col("a_cc") * F.col("d_cc") - F.col("b_cc") * F.col("c_cc"), 2)
                / (
                    (F.col("a_cc") + F.col("b_cc"))
                    * (F.col("c_cc") + F.col("d_cc"))
                    * (F.col("a_cc") + F.col("c_cc"))
                    * (F.col("b_cc") + F.col("d_cc"))
                ),
            )
            .withColumn("ror_signal", F.col("ror_lower_95") > 1)
            .withColumn("prr_signal", (F.col("prr") >= 2) & (F.col("chi_square") >= 4))
            .withColumn("combined_signal", F.col("ror_signal") & F.col("prr_signal"))
            .withColumn(
                "expected_count",
                F.col("drug_report_count")
                * F.col("reaction_report_count")
                / F.lit(float(args.total_reports)),
            )
            .withColumn("observed_expected_ratio", F.col("a") / F.col("expected_count"))
            .withColumn(
                "reports_per_1000_drug_reports",
                1000 * F.col("a") / F.col("drug_report_count"),
            )
        )

        output_columns = [
            "drug_name", "reaction_name", "pair_report_count", "drug_report_count",
            "reaction_report_count", "expected_count", "observed_expected_ratio",
            "ror", "ror_lower_95", "ror_upper_95", "prr", "chi_square",
            "reports_per_1000_drug_reports",
        ]
        scored.select(*output_columns, "ror_signal", "prr_signal", "combined_signal").write.mode(
            "overwrite"
        ).parquet(f"{root}/results/ror_prr_all")
        high = scored.filter(
            F.col("combined_signal")
            & (F.col("pair_report_count") >= args.high_confidence_count)
        )
        high.select(*output_columns).write.mode("overwrite").parquet(
            f"{root}/results/ror_prr_high_confidence"
        )

        top_support = high.orderBy(F.desc("pair_report_count")).limit(1000).collect()
        top_strength = high.orderBy(F.desc("ror_lower_95")).limit(1000).collect()
        local = Path(args.local_output)
        write_rows(local / "top_ror_prr_signals_by_support.csv", top_support, output_columns)
        write_rows(local / "top_ror_prr_signals_by_strength.csv", top_strength, output_columns)

        metrics = scored.agg(
            F.count("*").alias("evaluated"),
            F.sum(F.col("ror_signal").cast("long")).alias("ror_signals"),
            F.sum(F.col("prr_signal").cast("long")).alias("prr_signals"),
            F.sum(F.col("combined_signal").cast("long")).alias("combined_signals"),
            F.sum(F.col("continuity_corrected").cast("long")).alias("corrected"),
        ).first()
        high_count = high.count()
        summary = [
            f"TOTAL_REPORTS={args.total_reports}",
            f"TOTAL_PAIR_COMBINATIONS={pairs.count()}",
            f"EVALUATED_PAIRS_COUNT_GE_{args.minimum_pair_reports}={metrics['evaluated']}",
            f"CONTINUITY_CORRECTED_TABLES={metrics['corrected']}",
            f"ROR_SIGNALS={metrics['ror_signals']}",
            f"PRR_SIGNALS={metrics['prr_signals']}",
            f"COMBINED_SIGNALS={metrics['combined_signals']}",
            f"HIGH_CONFIDENCE_SIGNALS_COUNT_GE_{args.high_confidence_count}={high_count}",
        ]
        local.mkdir(parents=True, exist_ok=True)
        (local / "ror_prr_summary.txt").write_text("\n".join(summary) + "\n")
        print("\n".join(summary))
        print("SIGNAL_DETECTION_COMPLETED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
