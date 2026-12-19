#!/usr/bin/env python3
"""Prepare normalized report-level suspect-drug and reaction inputs.

The transformation prefers ``activesubstance`` and falls back to
``medicinalproduct``.  Names are normalized deterministically, then deduplicated
within each safety report before marginal counts are calculated.
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession, functions as F


def normalized_name(active: F.Column, product: F.Column) -> F.Column:
    source = F.when(
        active.isNotNull() & (F.length(F.trim(active)) > 0), active
    ).otherwise(product)
    cleaned = F.upper(F.trim(source))
    cleaned = F.regexp_replace(
        cleaned,
        r"\b\d+(?:\.\d+)?\s*(?:MCG|MG|G|KG|ML|L|IU|UNIT(?:S)?|MEQ|%)\b",
        " ",
    )
    cleaned = F.regexp_replace(
        cleaned,
        r"\b(?:TABLET|TABLETS|CAPSULE|CAPSULES|INJECTION|INJECTABLE|SOLUTION|"
        r"SUSPENSION|CREAM|OINTMENT|PATCH|SPRAY|SYRUP|POWDER|PEN|VIAL)\b",
        " ",
    )
    cleaned = F.regexp_replace(cleaned, r"[^A-Z0-9\\/+ -]", " ")
    return F.trim(F.regexp_replace(cleaned, r"\s+", " "))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input-root",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_latest_v2",
    )
    parser.add_argument(
        "--output-root",
        default="s3a://faers-output-ACCOUNT_ID/faers-portfolio/final_v1/signals",
    )
    parser.add_argument("--buckets", type=int, default=64)
    parser.add_argument("--minimum-marginal-reports", type=int, default=100)
    args = parser.parse_args()

    if "ACCOUNT_ID" in args.output_root:
        raise SystemExit("Replace ACCOUNT_ID or pass --output-root explicitly.")

    spark = SparkSession.builder.appName("faers-prepare-signal-inputs").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    source = args.input_root.rstrip("/")
    output = args.output_root.rstrip("/")

    try:
        reports = spark.read.parquet(f"{source}/reports").select(
            "safetyreportid"
        )
        drugs_raw = spark.read.parquet(f"{source}/drugs")
        reactions_raw = spark.read.parquet(f"{source}/reactions")

        print("Reading canonical drug table.")
        suspect = (
            drugs_raw.filter(F.col("drugcharacterization").cast("int").isin(1, 2))
            .withColumn(
                "name_source",
                F.when(
                    F.col("activesubstance").isNotNull()
                    & (F.length(F.trim("activesubstance")) > 0),
                    F.lit("ACTIVE_SUBSTANCE"),
                ).otherwise(F.lit("MEDICINAL_PRODUCT_FALLBACK")),
            )
            .withColumn(
                "drug_name",
                normalized_name(
                    F.col("activesubstance"), F.col("medicinalproduct")
                ),
            )
            .filter(F.length("drug_name") > 0)
            .select("safetyreportid", "drug_name", "name_source")
            .dropDuplicates(["safetyreportid", "drug_name"])
        )

        reactions = (
            reactions_raw.withColumn(
                "reaction_name", F.upper(F.trim(F.col("reactionmeddrapt")))
            )
            .filter(F.length("reaction_name") > 0)
            .select("safetyreportid", "reaction_name")
            .dropDuplicates(["safetyreportid", "reaction_name"])
        )

        drug_totals = suspect.groupBy("drug_name").agg(
            F.count("*").alias("drug_report_count")
        )
        reaction_totals = reactions.groupBy("reaction_name").agg(
            F.count("*").alias("reaction_report_count")
        )
        eligible_drugs = drug_totals.filter(
            F.col("drug_report_count") >= args.minimum_marginal_reports
        )
        eligible_reactions = reaction_totals.filter(
            F.col("reaction_report_count") >= args.minimum_marginal_reports
        )

        staged_drugs = (
            suspect.join(eligible_drugs.select("drug_name"), "drug_name")
            .withColumn(
                "report_bucket",
                F.pmod(F.xxhash64("safetyreportid"), F.lit(args.buckets)),
            )
            .repartition(args.buckets, "report_bucket")
        )
        staged_reactions = (
            reactions.join(
                eligible_reactions.select("reaction_name"), "reaction_name"
            )
            .withColumn(
                "report_bucket",
                F.pmod(F.xxhash64("safetyreportid"), F.lit(args.buckets)),
            )
            .repartition(args.buckets, "report_bucket")
        )

        print("Writing normalized suspect-drug report table.")
        staged_drugs.write.mode("overwrite").partitionBy("report_bucket").parquet(
            f"{output}/stage/suspect_drug_reports"
        )
        print("Writing standardized reaction report table.")
        staged_reactions.write.mode("overwrite").partitionBy("report_bucket").parquet(
            f"{output}/stage/reaction_reports"
        )
        eligible_drugs.write.mode("overwrite").parquet(
            f"{output}/marginals/drug_totals"
        )
        eligible_reactions.write.mode("overwrite").parquet(
            f"{output}/marginals/reaction_totals"
        )

        print(f"TOTAL_REPORTS={reports.count()}")
        print(f"SUSPECT_DRUG_REPORT_ROWS={suspect.count()}")
        print(f"REACTION_REPORT_ROWS={reactions.count()}")
        print(
            "ELIGIBLE_DRUGS_COUNT_GE_"
            f"{args.minimum_marginal_reports}={eligible_drugs.count()}"
        )
        print(
            "ELIGIBLE_REACTIONS_COUNT_GE_"
            f"{args.minimum_marginal_reports}={eligible_reactions.count()}"
        )
        print("SIGNAL_INPUT_PREPARATION_COMPLETED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
