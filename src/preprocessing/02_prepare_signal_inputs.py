import csv
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


SOURCE_BASE = (
    "s3a://YOUR_FAERS_INPUT_BUCKET/"
    "processed/faers_latest_v2"
)

OUTPUT_BASE = (
    "s3a://YOUR_FAERS_OUTPUT_BUCKET/"
    "faers-portfolio/final_v1/signals"
)

DRUG_STAGE = OUTPUT_BASE + "/stage/suspect_drug_reports"
REACTION_STAGE = OUTPUT_BASE + "/stage/reaction_reports"
DRUG_TOTALS = OUTPUT_BASE + "/marginals/drug_totals"
REACTION_TOTALS = OUTPUT_BASE + "/marginals/reaction_totals"

LOCAL_OUTPUT = "outputs/statistical_analysis"

PLACEHOLDERS = [
    "",
    "NULL",
    "NONE",
    "N/A",
    "NA",
    "UNKNOWN",
    "UNSPECIFIED",
    "NOT REPORTED",
    "NOT PROVIDED",
]

spark = (
    SparkSession.builder
    .appName("faers-prepare-signal-inputs")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

os.makedirs(LOCAL_OUTPUT, exist_ok=True)


def cleaned_text(column):
    return F.upper(
        F.trim(
            F.coalesce(
                column.cast("string"),
                F.lit(""),
            )
        )
    )


def valid_text(column):
    value = cleaned_text(column)

    return (
        (F.length(value) > 0)
        & (~value.isin(*PLACEHOLDERS))
    )


def normalize_drug_name(column):
    value = cleaned_text(column)

    # Remove trademarks and text inside brackets.
    value = F.regexp_replace(value, r"[®™]", " ")
    value = F.regexp_replace(value, r"\([^)]*\)", " ")
    value = F.regexp_replace(value, r"\[[^]]*\]", " ")

    # Remove dosage strengths such as 50 MG or 0.5 ML.
    value = F.regexp_replace(
        value,
        (
            r"\b[0-9]+(?:[.][0-9]+)?\s*"
            r"(?:MG|MCG|UG|G|KG|ML|L|MEQ|MMOL|IU|UNITS?|%)"
        ),
        " ",
    )

    # Remove common dosage-form words from fallback product names.
    value = F.regexp_replace(
        value,
        (
            r"\b(?:TABLET|TABLETS|CAPSULE|CAPSULES|"
            r"INJECTION|INJECTABLE|SOLUTION|SUSPENSION|"
            r"CREAM|OINTMENT|PATCH|SPRAY|SYRUP|POWDER|"
            r"CONCENTRATE|PEN|VIAL|SYRINGE)\b"
        ),
        " ",
    )

    # Standardize punctuation and whitespace.
    value = F.regexp_replace(value, r"[^A-Z0-9]+", " ")
    value = F.regexp_replace(value, r"\s+", " ")

    return F.trim(value)


print("Reading canonical drug table.")

drugs = spark.read.parquet(
    SOURCE_BASE + "/drugs"
).select(
    "safetyreportid",
    "safetyreportversion",
    "drugcharacterization",
    "medicinalproduct",
    "activesubstance",
)

active_valid = valid_text(F.col("activesubstance"))
product_valid = valid_text(F.col("medicinalproduct"))

selected_raw_name = (
    F.when(
        active_valid,
        cleaned_text(F.col("activesubstance")),
    )
    .when(
        product_valid,
        cleaned_text(F.col("medicinalproduct")),
    )
)

selected_source = (
    F.when(active_valid, F.lit("ACTIVE_SUBSTANCE"))
    .when(product_valid, F.lit("MEDICINAL_PRODUCT_FALLBACK"))
)

drug_reports = (
    drugs
    .filter(
        F.col("drugcharacterization").cast("int") == 1
    )
    .select(
        F.col("safetyreportid").cast("string").alias(
            "safetyreportid"
        ),
        F.col("safetyreportversion").cast("long").alias(
            "safetyreportversion"
        ),
        selected_raw_name.alias("source_drug_name"),
        normalize_drug_name(selected_raw_name).alias(
            "drug_name"
        ),
        selected_source.alias("drug_name_source"),
    )
    .filter(F.col("safetyreportid").isNotNull())
    .filter(F.col("drug_name").isNotNull())
    .filter(F.length(F.col("drug_name")) >= 2)
    .filter(~F.col("drug_name").isin(*PLACEHOLDERS))
    .dropDuplicates([
        "safetyreportid",
        "safetyreportversion",
        "drug_name",
    ])
    .withColumn(
        "report_bucket",
        F.pmod(
            F.xxhash64("safetyreportid"),
            F.lit(64),
        ).cast("int"),
    )
)

print("Writing normalized suspect-drug report table.")

(
    drug_reports
    .repartition(128, "report_bucket")
    .write
    .mode("overwrite")
    .partitionBy("report_bucket")
    .parquet(DRUG_STAGE)
)

print("Reading and standardizing reaction table.")

reactions = spark.read.parquet(
    SOURCE_BASE + "/reactions"
).select(
    "safetyreportid",
    "safetyreportversion",
    "reactionmeddrapt",
)

reaction_name = F.upper(
    F.trim(
        F.regexp_replace(
            F.coalesce(
                F.col("reactionmeddrapt").cast("string"),
                F.lit(""),
            ),
            r"\s+",
            " ",
        )
    )
)

reaction_reports = (
    reactions
    .select(
        F.col("safetyreportid").cast("string").alias(
            "safetyreportid"
        ),
        F.col("safetyreportversion").cast("long").alias(
            "safetyreportversion"
        ),
        reaction_name.alias("reaction_name"),
    )
    .filter(F.col("safetyreportid").isNotNull())
    .filter(F.length(F.col("reaction_name")) >= 2)
    .filter(~F.col("reaction_name").isin(*PLACEHOLDERS))
    .dropDuplicates([
        "safetyreportid",
        "safetyreportversion",
        "reaction_name",
    ])
    .withColumn(
        "report_bucket",
        F.pmod(
            F.xxhash64("safetyreportid"),
            F.lit(64),
        ).cast("int"),
    )
)

print("Writing standardized reaction report table.")

(
    reaction_reports
    .repartition(128, "report_bucket")
    .write
    .mode("overwrite")
    .partitionBy("report_bucket")
    .parquet(REACTION_STAGE)
)

print("Calculating drug and reaction marginal totals.")

saved_drugs = spark.read.parquet(DRUG_STAGE)
saved_reactions = spark.read.parquet(REACTION_STAGE)

drug_totals = (
    saved_drugs
    .groupBy("drug_name")
    .agg(
        F.count("*").alias("drug_report_count")
    )
)

reaction_totals = (
    saved_reactions
    .groupBy("reaction_name")
    .agg(
        F.count("*").alias("reaction_report_count")
    )
)

(
    drug_totals
    .write
    .mode("overwrite")
    .parquet(DRUG_TOTALS)
)

(
    reaction_totals
    .write
    .mode("overwrite")
    .parquet(REACTION_TOTALS)
)

drug_totals = spark.read.parquet(DRUG_TOTALS)
reaction_totals = spark.read.parquet(REACTION_TOTALS)

reports = spark.read.parquet(
    SOURCE_BASE + "/reports"
)

total_reports = reports.count()
suspect_drug_report_rows = saved_drugs.count()
reaction_report_rows = saved_reactions.count()
distinct_normalized_drugs = drug_totals.count()
distinct_reactions = reaction_totals.count()

eligible_drugs = drug_totals.filter(
    F.col("drug_report_count") >= 100
).count()

eligible_reactions = reaction_totals.filter(
    F.col("reaction_report_count") >= 100
).count()

name_statistics = saved_drugs.agg(
    F.approx_count_distinct(
        "source_drug_name",
        rsd=0.02,
    ).alias("raw_names"),
    F.approx_count_distinct(
        "drug_name",
        rsd=0.02,
    ).alias("normalized_names"),
).first()

source_counts = (
    saved_drugs
    .groupBy("drug_name_source")
    .count()
    .orderBy("drug_name_source")
    .collect()
)

summary_lines = [
    f"TOTAL_REPORTS={total_reports}",
    f"SUSPECT_DRUG_REPORT_ROWS={suspect_drug_report_rows}",
    f"REACTION_REPORT_ROWS={reaction_report_rows}",
    f"APPROX_RAW_DRUG_NAMES={name_statistics['raw_names']}",
    (
        "APPROX_NORMALIZED_DRUG_NAMES="
        f"{name_statistics['normalized_names']}"
    ),
    f"DISTINCT_NORMALIZED_DRUGS={distinct_normalized_drugs}",
    f"DISTINCT_REACTIONS={distinct_reactions}",
    f"ELIGIBLE_DRUGS_COUNT_GE_100={eligible_drugs}",
    f"ELIGIBLE_REACTIONS_COUNT_GE_100={eligible_reactions}",
]

for row in source_counts:
    summary_lines.append(
        "NAME_SOURCE_"
        f"{row['drug_name_source']}={row['count']}"
    )

summary_path = os.path.join(
    LOCAL_OUTPUT,
    "signal_input_summary.txt",
)

with open(
    summary_path,
    "w",
    encoding="utf-8",
) as handle:
    handle.write("\n".join(summary_lines) + "\n")

for line in summary_lines:
    print(line)

top_drugs = (
    drug_totals
    .orderBy(
        F.col("drug_report_count").desc(),
        F.col("drug_name"),
    )
    .limit(50)
    .collect()
)

top_drugs_path = os.path.join(
    LOCAL_OUTPUT,
    "top_normalized_suspect_drugs.csv",
)

with open(
    top_drugs_path,
    "w",
    newline="",
    encoding="utf-8",
) as handle:
    writer = csv.DictWriter(
        handle,
        fieldnames=[
            "drug_name",
            "drug_report_count",
        ],
    )
    writer.writeheader()

    for row in top_drugs:
        writer.writerow(row.asDict())

print(f"DRUG_STAGE={DRUG_STAGE}")
print(f"REACTION_STAGE={REACTION_STAGE}")
print(f"DRUG_TOTALS={DRUG_TOTALS}")
print(f"REACTION_TOTALS={REACTION_TOTALS}")
print(f"LOCAL_SUMMARY={summary_path}")
print(f"LOCAL_TOP_DRUGS={top_drugs_path}")
print("SIGNAL_INPUT_PREPARATION_COMPLETED")

spark.stop()
