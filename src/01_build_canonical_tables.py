#!/usr/bin/env python3
"""Build version-aware FAERS analytical tables using distributed Spark writes."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession, Window, functions as F

from faers_schema import (
    REPORT_JSON_SCHEMA,
    age_group,
    age_years,
    normalize_text,
    parse_faers_date,
    s3a,
    sex_label,
    yes_flag,
)


def write_table(frame, path: str, mode: str, partitions: int) -> None:
    prepared = frame
    if partitions > 0:
        prepared = prepared.repartition(partitions, "receipt_year", "report_id")
    (
        prepared.write.mode(mode)
        .option("compression", "snappy")
        .partitionBy("receipt_year")
        .parquet(path)
    )


def write_pairs_table(spark, destination: str, mode: str, partitions: int) -> None:
    """Build pairs from committed narrow tables so core canonical tables stay reusable."""
    committed_drugs = spark.read.parquet(f"{destination}/drugs")
    committed_reactions = spark.read.parquet(f"{destination}/reactions")
    suspect = committed_drugs.filter(F.col("is_suspect") == 1).select(
        "report_id", "receipt_year", "drug_name"
    )
    pairs = (
        suspect.join(
            committed_reactions.select("report_id", "reaction_term"),
            "report_id",
            "inner",
        )
        .dropDuplicates(["report_id", "drug_name", "reaction_term"])
        .select("report_id", "receipt_year", "drug_name", "reaction_term")
    )
    write_table(
        pairs,
        f"{destination}/suspect_drug_reaction_pairs",
        mode,
        partitions,
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_full",
    )
    parser.add_argument(
        "--output",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_analytics_v1",
    )
    parser.add_argument(
        "--mode",
        choices=["errorifexists", "overwrite"],
        default="errorifexists",
        help="Use overwrite only after reviewing the existing versioned output.",
    )
    parser.add_argument(
        "--partitions",
        type=int,
        default=200,
        help="Output partitions per table before partitioning by year; tune for the cluster.",
    )
    parser.add_argument(
        "--write-pairs",
        action="store_true",
        help="Write the large suspect-drug/reaction pair table used for signals and clustering.",
    )
    parser.add_argument(
        "--pairs-only",
        action="store_true",
        help="Build only the pair table from already committed drugs and reactions.",
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("FAERS-01-Canonical-Tables").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

    source = s3a(args.input).rstrip("/")
    destination = s3a(args.output).rstrip("/")

    if args.pairs_only:
        try:
            write_pairs_table(spark, destination, args.mode, args.partitions)
            print("Pair-table build completed.")
        finally:
            spark.stop()
        return

    try:
        raw = (
            spark.read.option("basePath", source)
            .parquet(f"{source}/year=*/quarter=*/*.parquet")
            .withColumn("_source_file", F.input_file_name())
            .withColumn("report_id", F.trim("safetyreportid"))
            .withColumn(
                "version_number",
                F.regexp_extract(F.trim("safetyreportversion"), r"([0-9]+)", 1).cast(
                    "long"
                ),
            )
            .withColumn("receipt_date", parse_faers_date(F.col("receiptdate")))
            .withColumn("receive_date", parse_faers_date(F.col("receivedate")))
        )

        valid = raw.filter(F.col("report_id").isNotNull() & (F.length("report_id") > 0))
        latest_window = Window.partitionBy("report_id").orderBy(
            F.col("version_number").desc_nulls_last(),
            F.col("receipt_date").desc_nulls_last(),
            F.col("receive_date").desc_nulls_last(),
            F.col("_source_file").desc(),
        )
        latest = (
            valid.withColumn("_latest_rank", F.row_number().over(latest_window))
            .filter(F.col("_latest_rank") == 1)
            .drop("_latest_rank", "_source_file")
            # Parse the large JSON payload only after selecting the latest report version.
            .withColumn("details", F.from_json("report_json", REPORT_JSON_SCHEMA))
            .withColumn(
                "event_date", F.coalesce(F.col("receipt_date"), F.col("receive_date"))
            )
            .withColumn("receipt_year", F.year("event_date"))
            .withColumn("receipt_quarter", F.quarter("event_date"))
            .withColumn("receipt_month", F.month("event_date"))
            # Keep only fields needed by downstream canonical tables. Dropping
            # report_json avoids caching both the raw JSON and parsed struct.
            .select(
                "report_id",
                "safetyreportversion",
                "version_number",
                "receive_date",
                "receipt_date",
                "event_date",
                "receipt_year",
                "receipt_quarter",
                "receipt_month",
                "serious",
                "patientonsetage",
                "patientonsetageunit",
                "patientsex",
                "details",
            )
        )

        # Break the expensive global de-duplication lineage at S3 rather than
        # caching the full nested dataset on worker disks.
        stage_path = f"{destination}/_staging_latest"
        print(f"Writing disk-safe latest-report stage to {stage_path}")
        write_table(latest, stage_path, "overwrite", args.partitions)
        latest = spark.read.parquet(stage_path)

        version_summary = (
            valid.groupBy("report_id")
            .agg(
                F.count("*").alias("source_rows"),
                F.countDistinct("version_number").alias("distinct_versions"),
                F.min("version_number").alias("first_version_number"),
                F.max("version_number").alias("latest_version_number"),
                F.min("receipt_date").alias("first_receipt_date"),
                F.max("receipt_date").alias("latest_receipt_date"),
            )
            .withColumn(
                "had_multiple_versions", (F.col("distinct_versions") > 1).cast("int")
            )
            .withColumn(
                "update_span_days",
                F.datediff(F.col("latest_receipt_date"), F.col("first_receipt_date")),
            )
            .withColumn("receipt_year", F.year("latest_receipt_date"))
        )

        raw_age = F.coalesce(
            F.col("patientonsetage"), F.col("details.patient.patientonsetage")
        )
        raw_age_unit = F.coalesce(
            F.col("patientonsetageunit"),
            F.col("details.patient.patientonsetageunit"),
        )
        converted_age = age_years(raw_age, raw_age_unit)
        raw_sex = F.coalesce(F.col("patientsex"), F.col("details.patient.patientsex"))

        reports = latest.select(
            "report_id",
            F.col("safetyreportversion").alias("report_version"),
            "version_number",
            "receive_date",
            "receipt_date",
            "event_date",
            "receipt_year",
            "receipt_quarter",
            "receipt_month",
            F.trim("serious").alias("serious_code"),
            F.when(F.trim("serious") == "1", 1)
            .when(F.trim("serious") == "2", 0)
            .alias("serious_label"),
            sex_label(raw_sex).alias("patient_sex"),
            converted_age.alias("age_years"),
            age_group(converted_age).alias("age_group"),
            F.col("details.patient.patientweight").cast("double").alias("weight_kg"),
            yes_flag(F.col("details.seriousnessdeath")).alias("death_flag"),
            yes_flag(F.col("details.seriousnesshospitalization")).alias(
                "hospitalization_flag"
            ),
            yes_flag(F.col("details.seriousnesslifethreatening")).alias(
                "life_threatening_flag"
            ),
            yes_flag(F.col("details.seriousnessdisabling")).alias("disability_flag"),
            yes_flag(F.col("details.seriousnesscongenitalanomali")).alias(
                "congenital_anomaly_flag"
            ),
            yes_flag(F.col("details.seriousnessother")).alias("other_serious_flag"),
            F.coalesce(
                F.col("details.primarysource.reportercountry"),
                F.col("details.receivecountry"),
            ).alias("reporter_country"),
            F.col("details.primarysource.qualification").alias(
                "reporter_qualification"
            ),
        )

        exploded_drugs = latest.select(
            "report_id",
            "receipt_year",
            F.posexplode(F.col("details.patient.drug")).alias("drug_index", "drug"),
        )
        preferred_drug_name = F.coalesce(
            F.col("drug.activesubstance.activesubstancename"),
            F.element_at(F.col("drug.openfda.generic_name"), 1),
            F.col("drug.medicinalproduct"),
        )
        drugs = (
            exploded_drugs.select(
                "report_id",
                "receipt_year",
                "drug_index",
                normalize_text(preferred_drug_name).alias("drug_name"),
                normalize_text(F.col("drug.medicinalproduct")).alias(
                    "medicinal_product_raw"
                ),
                normalize_text(F.col("drug.activesubstance.activesubstancename")).alias(
                    "active_substance"
                ),
                F.trim(F.col("drug.drugcharacterization")).alias("drug_role_code"),
                normalize_text(F.col("drug.drugindication")).alias("drug_indication"),
                normalize_text(F.col("drug.route")).alias("administration_route"),
            )
            .filter(F.col("drug_name").isNotNull() & (F.length("drug_name") > 0))
            .withColumn(
                "is_suspect", F.col("drug_role_code").isin("1", "2").cast("int")
            )
            .withColumn(
                "is_primary_suspect", (F.col("drug_role_code") == "1").cast("int")
            )
            .dropDuplicates(
                ["report_id", "drug_name", "drug_role_code", "drug_indication"]
            )
        )

        reactions = (
            latest.select(
                "report_id",
                "receipt_year",
                F.posexplode(F.col("details.patient.reaction")).alias(
                    "reaction_index", "reaction"
                ),
            )
            .select(
                "report_id",
                "receipt_year",
                "reaction_index",
                normalize_text(F.col("reaction.reactionmeddrapt")).alias(
                    "reaction_term"
                ),
                F.trim(F.col("reaction.reactionoutcome")).alias(
                    "reaction_outcome_code"
                ),
            )
            .filter(
                F.col("reaction_term").isNotNull()
                & (F.length("reaction_term") > 0)
            )
            .dropDuplicates(["report_id", "reaction_term"])
        )

        print(f"Writing canonical tables to {destination}")
        write_table(reports, f"{destination}/reports", args.mode, args.partitions)
        write_table(
            version_summary,
            f"{destination}/report_version_summary",
            args.mode,
            args.partitions,
        )
        write_table(drugs, f"{destination}/drugs", args.mode, args.partitions)
        write_table(reactions, f"{destination}/reactions", args.mode, args.partitions)

        if args.write_pairs:
            write_pairs_table(spark, destination, args.mode, args.partitions)

        print("Canonical build completed. Run 02_validate_canonical.py next.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

