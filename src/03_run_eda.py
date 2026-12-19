#!/usr/bin/env python3
"""Produce report-ready aggregate EDA tables from canonical FAERS data."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession, Window, functions as F

from faers_schema import s3a


def path_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return bool(filesystem.exists(hadoop_path))


def save_csv(frame, path: str, mode: str) -> None:
    (
        frame.coalesce(1)
        .write.mode(mode)
        .option("header", "true")
        .csv(path)
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_analytics_v1",
    )
    parser.add_argument(
        "--output",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/results/eda_v1",
    )
    parser.add_argument("--top-n", type=int, default=25)
    parser.add_argument(
        "--mode", choices=["errorifexists", "overwrite"], default="errorifexists"
    )
    parser.add_argument(
        "--primary-only",
        action="store_true",
        help="Use drug role 1 only. Default includes primary and secondary suspects.",
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("FAERS-03-EDA").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    root = s3a(args.input).rstrip("/")
    output = s3a(args.output).rstrip("/")

    try:
        reports = spark.read.parquet(f"{root}/reports").cache()
        versions = spark.read.parquet(f"{root}/report_version_summary")
        drugs = spark.read.parquet(f"{root}/drugs")
        reactions = spark.read.parquet(f"{root}/reactions")

        role_filter = F.col("is_primary_suspect") == 1 if args.primary_only else F.col(
            "is_suspect"
        ) == 1
        suspect = drugs.filter(role_filter)

        by_period = (
            reports.groupBy("receipt_year", "receipt_quarter")
            .agg(F.countDistinct("report_id").alias("reports"))
            .orderBy("receipt_year", "receipt_quarter")
        )

        missingness = (
            reports.groupBy("receipt_year")
            .agg(
                F.countDistinct("report_id").alias("reports"),
                F.avg(F.col("age_years").isNull().cast("double")).alias(
                    "age_missing_rate"
                ),
                F.avg((F.col("patient_sex") == "Unknown").cast("double")).alias(
                    "sex_unknown_rate"
                ),
                F.avg(F.col("serious_label").isNull().cast("double")).alias(
                    "serious_missing_rate"
                ),
            )
            .orderBy("receipt_year")
        )

        demographics = (
            reports.groupBy("receipt_year", "age_group", "patient_sex")
            .agg(F.countDistinct("report_id").alias("reports"))
            .orderBy("receipt_year", "age_group", "patient_sex")
        )

        seriousness = (
            reports.groupBy("receipt_year", "serious_label")
            .agg(F.countDistinct("report_id").alias("reports"))
            .orderBy("receipt_year", "serious_label")
        )

        top_drugs = (
            suspect.groupBy("drug_name")
            .agg(F.countDistinct("report_id").alias("reports"))
            .orderBy(F.desc("reports"), "drug_name")
            .limit(args.top_n)
        )

        top_indications = (
            suspect.filter(F.col("drug_indication").isNotNull())
            .groupBy("drug_name", "drug_indication")
            .agg(F.countDistinct("report_id").alias("reports"))
            .orderBy(F.desc("reports"), "drug_name", "drug_indication")
            .limit(args.top_n * 5)
        )

        top_reactions = (
            reactions.groupBy("reaction_term")
            .agg(F.countDistinct("report_id").alias("reports"))
            .orderBy(F.desc("reports"), "reaction_term")
            .limit(args.top_n)
        )

        outcomes = (
            reports.groupBy("age_group", "patient_sex")
            .agg(
                F.countDistinct("report_id").alias("reports"),
                F.avg("hospitalization_flag").alias("hospitalization_share"),
                F.avg("death_flag").alias("death_share"),
            )
            .orderBy("age_group", "patient_sex")
        )

        first_periods = (
            versions.filter(F.col("first_receipt_date").isNotNull())
            .withColumn("year", F.year("first_receipt_date"))
            .withColumn("quarter", F.quarter("first_receipt_date"))
            .groupBy("year", "quarter")
            .agg(F.countDistinct("report_id").alias("reports"))
            .withColumn("date_definition", F.lit("first_receipt_across_versions"))
        )
        latest_periods = (
            versions.filter(F.col("latest_receipt_date").isNotNull())
            .withColumn("year", F.year("latest_receipt_date"))
            .withColumn("quarter", F.quarter("latest_receipt_date"))
            .groupBy("year", "quarter")
            .agg(F.countDistinct("report_id").alias("reports"))
            .withColumn("date_definition", F.lit("latest_receipt_across_versions"))
        )
        version_timing = first_periods.unionByName(latest_periods).orderBy(
            "year", "quarter", "date_definition"
        )

        reaction_demo_window = Window.partitionBy(
            "age_group", "patient_sex"
        ).orderBy(F.desc("reports"), "reaction_term")
        reactions_by_demographic = (
            reactions.select("report_id", "reaction_term")
            .join(
                reports.select("report_id", "age_group", "patient_sex"),
                "report_id",
                "inner",
            )
            .groupBy("age_group", "patient_sex", "reaction_term")
            .agg(F.countDistinct("report_id").alias("reports"))
            .withColumn("rank_within_group", F.row_number().over(reaction_demo_window))
            .filter(F.col("rank_within_group") <= F.lit(10))
            .orderBy("age_group", "patient_sex", "rank_within_group")
        )

        pair_path = f"{root}/suspect_drug_reaction_pairs"
        if (not args.primary_only) and path_exists(spark, pair_path):
            pairs = spark.read.parquet(pair_path).select(
                "report_id", "drug_name", "reaction_term"
            )
        else:
            pairs = (
                suspect.select("report_id", "drug_name")
                .dropDuplicates()
                .join(
                    reactions.select("report_id", "reaction_term").dropDuplicates(),
                    "report_id",
                    "inner",
                )
                .dropDuplicates(["report_id", "drug_name", "reaction_term"])
            )
        drug_totals = suspect.groupBy("drug_name").agg(
            F.countDistinct("report_id").alias("drug_reports")
        )
        top_drug_names = top_drugs.select("drug_name")
        drug_reactions = (
            pairs.join(F.broadcast(top_drug_names), "drug_name", "inner")
            .groupBy("drug_name", "reaction_term")
            .agg(F.countDistinct("report_id").alias("pair_reports"))
            .join(drug_totals, "drug_name")
            .withColumn(
                "share_of_drug_reports", F.col("pair_reports") / F.col("drug_reports")
            )
            .orderBy("drug_name", F.desc("pair_reports"), "reaction_term")
        )

        outcomes_by_top_drug = (
            suspect.select("report_id", "drug_name")
            .dropDuplicates()
            .join(F.broadcast(top_drug_names), "drug_name", "inner")
            .join(
                reports.select(
                    "report_id", "hospitalization_flag", "death_flag"
                ),
                "report_id",
                "inner",
            )
            .groupBy("drug_name")
            .agg(
                F.countDistinct("report_id").alias("reports"),
                F.avg("hospitalization_flag").alias("hospitalization_share"),
                F.avg("death_flag").alias("death_share"),
            )
            .orderBy(F.desc("reports"), "drug_name")
        )

        tables = {
            "01_reports_by_quarter": by_period,
            "02_missingness_by_year": missingness,
            "03_demographics": demographics,
            "04_seriousness": seriousness,
            "05_top_suspect_drugs": top_drugs,
            "06_top_indications": top_indications,
            "07_top_reactions": top_reactions,
            "08_outcomes_by_demographic": outcomes,
            "09_reactions_by_top_drug": drug_reactions,
            "10_first_vs_latest_receipt": version_timing,
            "11_top_reactions_by_demographic": reactions_by_demographic,
            "12_outcomes_by_top_drug": outcomes_by_top_drug,
        }
        for name, frame in tables.items():
            print(f"Writing {name}")
            save_csv(frame, f"{output}/{name}", args.mode)

        print(f"EDA tables saved to {output}")
    finally:
        try:
            reports.unpersist()
        except UnboundLocalError:
            pass
        spark.stop()


if __name__ == "__main__":
    main()

