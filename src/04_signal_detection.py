#!/usr/bin/env python3
"""Calculate report-level ROR and PRR disproportionality statistics."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession, functions as F

from faers_schema import s3a


def path_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return bool(fs.exists(hadoop_path))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_analytics_v1",
    )
    parser.add_argument(
        "--output",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/results/signals_v1",
    )
    parser.add_argument("--min-pair-reports", type=int, default=10)
    parser.add_argument("--top-n", type=int, default=1000)
    parser.add_argument(
        "--mode", choices=["errorifexists", "overwrite"], default="errorifexists"
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("FAERS-04-ROR-PRR").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    root = s3a(args.input).rstrip("/")
    output = s3a(args.output).rstrip("/")

    try:
        reports = spark.read.parquet(f"{root}/reports").select("report_id")
        total_reports = reports.select("report_id").distinct().count()
        if total_reports == 0:
            raise RuntimeError("The reports table is empty.")

        drugs = (
            spark.read.parquet(f"{root}/drugs")
            .filter(F.col("is_suspect") == 1)
            .select("report_id", "drug_name")
            .dropDuplicates()
        )
        reactions = (
            spark.read.parquet(f"{root}/reactions")
            .select("report_id", "reaction_term")
            .dropDuplicates()
        )

        pair_path = f"{root}/suspect_drug_reaction_pairs"
        if path_exists(spark, pair_path):
            pairs = spark.read.parquet(pair_path).select(
                "report_id", "drug_name", "reaction_term"
            )
        else:
            pairs = drugs.join(reactions, "report_id", "inner")

        pairs = pairs.dropDuplicates(["report_id", "drug_name", "reaction_term"])

        drug_totals = drugs.groupBy("drug_name").agg(
            F.count("*").alias("drug_reports")
        )
        reaction_totals = reactions.groupBy("reaction_term").agg(
            F.count("*").alias("reaction_reports")
        )
        pair_totals = pairs.groupBy("drug_name", "reaction_term").agg(
            F.count("*").alias("a")
        )

        cells = (
            pair_totals.filter(F.col("a") >= args.min_pair_reports)
            .join(drug_totals, "drug_name")
            .join(reaction_totals, "reaction_term")
            .withColumn("b", F.col("drug_reports") - F.col("a"))
            .withColumn("c", F.col("reaction_reports") - F.col("a"))
            .withColumn(
                "d",
                F.lit(total_reports)
                - F.col("a")
                - F.col("b")
                - F.col("c"),
            )
            .filter(
                (F.col("a") > 0)
                & (F.col("b") > 0)
                & (F.col("c") > 0)
                & (F.col("d") > 0)
            )
        )

        signals = (
            cells.withColumn(
                "ror", (F.col("a") * F.col("d")) / (F.col("b") * F.col("c"))
            )
            .withColumn(
                "ror_standard_error",
                F.sqrt(
                    1 / F.col("a")
                    + 1 / F.col("b")
                    + 1 / F.col("c")
                    + 1 / F.col("d")
                ),
            )
            .withColumn(
                "ror_ci_lower",
                F.exp(F.log("ror") - F.lit(1.96) * F.col("ror_standard_error")),
            )
            .withColumn(
                "ror_ci_upper",
                F.exp(F.log("ror") + F.lit(1.96) * F.col("ror_standard_error")),
            )
            .withColumn(
                "prr",
                (F.col("a") / (F.col("a") + F.col("b")))
                / (F.col("c") / (F.col("c") + F.col("d"))),
            )
            .withColumn(
                "passes_screen",
                (
                    (F.col("a") >= F.lit(args.min_pair_reports))
                    & (F.col("ror_ci_lower") > F.lit(1.0))
                    & (F.col("prr") >= F.lit(2.0))
                ).cast("int"),
            )
            .select(
                "drug_name",
                "reaction_term",
                F.col("a").alias("pair_reports"),
                "drug_reports",
                "reaction_reports",
                "ror",
                "ror_ci_lower",
                "ror_ci_upper",
                "prr",
                "passes_screen",
            )
        )

        signals.write.mode(args.mode).parquet(f"{output}/all_signals_parquet")
        (
            signals.orderBy(
                F.desc("passes_screen"), F.desc("ror_ci_lower"), F.desc("pair_reports")
            )
            .limit(args.top_n)
            .coalesce(1)
            .write.mode(args.mode)
            .option("header", "true")
            .csv(f"{output}/top_signals_csv")
        )
        print(
            f"Signal results saved to {output}. These are reporting associations, "
            "not evidence that a drug caused an event."
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

