import argparse
import csv
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


TOTAL_REPORTS = 20_644_682
MIN_PAIR_REPORTS = 3
HIGH_CONFIDENCE_REPORTS = 50

BASE = (
    "s3a://YOUR_FAERS_OUTPUT_BUCKET/"
    "faers-portfolio/final_v1/signals"
)

PARTIAL_COUNTS = BASE + "/pairs/partial_pair_counts"
PAIR_COUNTS = BASE + "/pairs/pair_counts_all"
DRUG_TOTALS = BASE + "/marginals/drug_totals"
REACTION_TOTALS = BASE + "/marginals/reaction_totals"

SIGNALS_ALL = BASE + "/results/ror_prr_all"
SIGNALS_HIGH = (
    BASE + "/results/ror_prr_high_confidence"
)

LOCAL_OUTPUT = "outputs/statistical_analysis"

parser = argparse.ArgumentParser()

parser.add_argument(
    "--rebuild-pairs",
    action="store_true",
    help="Rebuild global pair counts even if they already exist.",
)

args = parser.parse_args()

spark = (
    SparkSession.builder
    .appName("faers-ror-prr-signal-detection")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

os.makedirs(LOCAL_OUTPUT, exist_ok=True)

hadoop_path = spark._jvm.org.apache.hadoop.fs.Path
filesystem = hadoop_path(BASE).getFileSystem(
    spark._jsc.hadoopConfiguration()
)


def success_exists(path):
    return filesystem.exists(
        hadoop_path(path + "/_SUCCESS")
    )


print(f"TOTAL_REPORTS={TOTAL_REPORTS}", flush=True)

if success_exists(PAIR_COUNTS) and not args.rebuild_pairs:
    print(
        "PAIR_AGGREGATION_SKIPPED=existing_output",
        flush=True,
    )
else:
    print(
        "Aggregating 64 partial pair-count tables.",
        flush=True,
    )

    partial = spark.read.parquet(
        PARTIAL_COUNTS
    ).select(
        "drug_name",
        "reaction_name",
        "pair_report_count",
    )

    pair_counts = (
        partial
        .groupBy(
            "drug_name",
            "reaction_name",
        )
        .agg(
            F.sum("pair_report_count")
            .cast("long")
            .alias("pair_report_count")
        )
    )

    (
        pair_counts
        .write
        .mode("overwrite")
        .parquet(PAIR_COUNTS)
    )

    print(
        "PAIR_AGGREGATION_COMPLETED",
        flush=True,
    )

pair_counts = spark.read.parquet(PAIR_COUNTS)

total_pair_combinations = pair_counts.count()

print(
    f"TOTAL_PAIR_COMBINATIONS={total_pair_combinations}",
    flush=True,
)

drug_totals = (
    spark.read.parquet(DRUG_TOTALS)
    .filter(F.col("drug_report_count") >= 100)
    .select(
        "drug_name",
        "drug_report_count",
    )
)

reaction_totals = (
    spark.read.parquet(REACTION_TOTALS)
    .filter(F.col("reaction_report_count") >= 100)
    .select(
        "reaction_name",
        "reaction_report_count",
    )
)

print("Building contingency tables.", flush=True)

joined = (
    pair_counts
    .filter(
        F.col("pair_report_count")
        >= MIN_PAIR_REPORTS
    )
    .join(
        F.broadcast(drug_totals),
        on="drug_name",
        how="inner",
    )
    .join(
        F.broadcast(reaction_totals),
        on="reaction_name",
        how="inner",
    )
)

# Standard pharmacovigilance 2x2 table:
#
#                    Reaction       Other reactions
# Drug present           a                  b
# Drug absent            c                  d

cells = (
    joined
    .withColumn(
        "cell_a",
        F.col("pair_report_count").cast("long"),
    )
    .withColumn(
        "cell_b",
        (
            F.col("drug_report_count")
            - F.col("pair_report_count")
        ).cast("long"),
    )
    .withColumn(
        "cell_c",
        (
            F.col("reaction_report_count")
            - F.col("pair_report_count")
        ).cast("long"),
    )
    .withColumn(
        "cell_d",
        (
            F.lit(TOTAL_REPORTS)
            - F.col("drug_report_count")
            - F.col("reaction_report_count")
            + F.col("pair_report_count")
        ).cast("long"),
    )
    .withColumn(
        "valid_contingency_table",
        (
            (F.col("cell_a") >= 0)
            & (F.col("cell_b") >= 0)
            & (F.col("cell_c") >= 0)
            & (F.col("cell_d") >= 0)
        ),
    )
    .withColumn(
        "continuity_correction",
        (
            (F.col("cell_a") == 0)
            | (F.col("cell_b") == 0)
            | (F.col("cell_c") == 0)
            | (F.col("cell_d") == 0)
        ),
    )
)

correction = F.when(
    F.col("continuity_correction"),
    F.lit(0.5),
).otherwise(F.lit(0.0))

corrected = (
    cells
    .withColumn(
        "a_corrected",
        F.col("cell_a").cast("double")
        + correction,
    )
    .withColumn(
        "b_corrected",
        F.col("cell_b").cast("double")
        + correction,
    )
    .withColumn(
        "c_corrected",
        F.col("cell_c").cast("double")
        + correction,
    )
    .withColumn(
        "d_corrected",
        F.col("cell_d").cast("double")
        + correction,
    )
)

metrics = (
    corrected
    .withColumn(
        "expected_count",
        (
            F.col("drug_report_count").cast("double")
            * F.col("reaction_report_count").cast("double")
            / F.lit(float(TOTAL_REPORTS))
        ),
    )
    .withColumn(
        "observed_expected_ratio",
        (
            F.col("pair_report_count").cast("double")
            / F.col("expected_count")
        ),
    )
    .withColumn(
        "ror",
        (
            F.col("a_corrected")
            * F.col("d_corrected")
        ) / (
            F.col("b_corrected")
            * F.col("c_corrected")
        ),
    )
    .withColumn(
        "ror_standard_error",
        F.sqrt(
            (F.lit(1.0) / F.col("a_corrected"))
            + (F.lit(1.0) / F.col("b_corrected"))
            + (F.lit(1.0) / F.col("c_corrected"))
            + (F.lit(1.0) / F.col("d_corrected"))
        ),
    )
    .withColumn(
        "ror_lower_95",
        F.exp(
            F.log(F.col("ror"))
            - F.lit(1.96)
            * F.col("ror_standard_error")
        ),
    )
    .withColumn(
        "ror_upper_95",
        F.exp(
            F.log(F.col("ror"))
            + F.lit(1.96)
            * F.col("ror_standard_error")
        ),
    )
    .withColumn(
        "prr",
        (
            F.col("a_corrected")
            / (
                F.col("a_corrected")
                + F.col("b_corrected")
            )
        ) / (
            F.col("c_corrected")
            / (
                F.col("c_corrected")
                + F.col("d_corrected")
            )
        ),
    )
)

corrected_total = (
    F.col("a_corrected")
    + F.col("b_corrected")
    + F.col("c_corrected")
    + F.col("d_corrected")
)

chi_numerator = (
    corrected_total
    * F.pow(
        (
            F.col("a_corrected")
            * F.col("d_corrected")
        ) - (
            F.col("b_corrected")
            * F.col("c_corrected")
        ),
        2,
    )
)

chi_denominator = (
    (
        F.col("a_corrected")
        + F.col("b_corrected")
    )
    * (
        F.col("c_corrected")
        + F.col("d_corrected")
    )
    * (
        F.col("a_corrected")
        + F.col("c_corrected")
    )
    * (
        F.col("b_corrected")
        + F.col("d_corrected")
    )
)

metrics = (
    metrics
    .withColumn(
        "chi_square",
        chi_numerator / chi_denominator,
    )
    .withColumn(
        "ror_signal",
        (
            F.col("valid_contingency_table")
            & (F.col("pair_report_count") >= 3)
            & (F.col("ror_lower_95") > 1.0)
        ),
    )
    .withColumn(
        "prr_signal",
        (
            F.col("valid_contingency_table")
            & (F.col("pair_report_count") >= 3)
            & (F.col("prr") >= 2.0)
            & (F.col("chi_square") >= 4.0)
        ),
    )
    .withColumn(
        "combined_signal",
        (
            F.col("ror_signal")
            & F.col("prr_signal")
        ),
    )
    .withColumn(
        "high_confidence_signal",
        (
            F.col("ror_signal")
            & F.col("prr_signal")
            & (
                F.col("pair_report_count")
                >= HIGH_CONFIDENCE_REPORTS
            )
        ),
    )
    .withColumn(
        "reports_per_1000_drug_reports",
        (
            F.col("pair_report_count").cast("double")
            / F.col("drug_report_count")
            * F.lit(1000.0)
        ),
    )
)

output_columns = [
    "drug_name",
    "reaction_name",
    "pair_report_count",
    "drug_report_count",
    "reaction_report_count",
    "cell_a",
    "cell_b",
    "cell_c",
    "cell_d",
    "expected_count",
    "observed_expected_ratio",
    "ror",
    "ror_standard_error",
    "ror_lower_95",
    "ror_upper_95",
    "prr",
    "chi_square",
    "reports_per_1000_drug_reports",
    "continuity_correction",
    "valid_contingency_table",
    "ror_signal",
    "prr_signal",
    "combined_signal",
    "high_confidence_signal",
]

print("Writing complete ROR/PRR results.", flush=True)

(
    metrics
    .select(*output_columns)
    .write
    .mode("overwrite")
    .parquet(SIGNALS_ALL)
)

saved_metrics = spark.read.parquet(SIGNALS_ALL)

high_confidence = saved_metrics.filter(
    F.col("high_confidence_signal")
)

(
    high_confidence
    .write
    .mode("overwrite")
    .parquet(SIGNALS_HIGH)
)

summary = saved_metrics.agg(
    F.count("*").alias("evaluated_pairs"),
    F.sum(
        F.when(
            ~F.col("valid_contingency_table"),
            1,
        ).otherwise(0)
    ).alias("invalid_tables"),
    F.sum(
        F.when(
            F.col("continuity_correction"),
            1,
        ).otherwise(0)
    ).alias("corrected_tables"),
    F.sum(
        F.when(
            F.col("ror_signal"),
            1,
        ).otherwise(0)
    ).alias("ror_signals"),
    F.sum(
        F.when(
            F.col("prr_signal"),
            1,
        ).otherwise(0)
    ).alias("prr_signals"),
    F.sum(
        F.when(
            F.col("combined_signal"),
            1,
        ).otherwise(0)
    ).alias("combined_signals"),
    F.sum(
        F.when(
            F.col("high_confidence_signal"),
            1,
        ).otherwise(0)
    ).alias("high_confidence_signals"),
    F.approx_count_distinct(
        "drug_name",
        rsd=0.02,
    ).alias("evaluated_drugs"),
    F.approx_count_distinct(
        "reaction_name",
        rsd=0.02,
    ).alias("evaluated_reactions"),
).first()

summary_lines = [
    f"TOTAL_REPORTS={TOTAL_REPORTS}",
    (
        "TOTAL_PAIR_COMBINATIONS="
        f"{total_pair_combinations}"
    ),
    (
        "EVALUATED_PAIRS_COUNT_GE_3="
        f"{summary['evaluated_pairs']}"
    ),
    (
        "INVALID_CONTINGENCY_TABLES="
        f"{summary['invalid_tables']}"
    ),
    (
        "CONTINUITY_CORRECTED_TABLES="
        f"{summary['corrected_tables']}"
    ),
    f"ROR_SIGNALS={summary['ror_signals']}",
    f"PRR_SIGNALS={summary['prr_signals']}",
    (
        "COMBINED_SIGNALS="
        f"{summary['combined_signals']}"
    ),
    (
        "HIGH_CONFIDENCE_SIGNALS_COUNT_GE_50="
        f"{summary['high_confidence_signals']}"
    ),
    (
        "EVALUATED_DRUGS_APPROX="
        f"{summary['evaluated_drugs']}"
    ),
    (
        "EVALUATED_REACTIONS_APPROX="
        f"{summary['evaluated_reactions']}"
    ),
]

summary_path = os.path.join(
    LOCAL_OUTPUT,
    "ror_prr_summary.txt",
)

with open(
    summary_path,
    "w",
    encoding="utf-8",
) as handle:
    handle.write("\n".join(summary_lines) + "\n")

for line in summary_lines:
    print(line, flush=True)

top_fields = [
    "drug_name",
    "reaction_name",
    "pair_report_count",
    "drug_report_count",
    "reaction_report_count",
    "expected_count",
    "observed_expected_ratio",
    "ror",
    "ror_lower_95",
    "ror_upper_95",
    "prr",
    "chi_square",
    "reports_per_1000_drug_reports",
]


def write_csv(rows, path):
    with open(
        path,
        "w",
        newline="",
        encoding="utf-8",
    ) as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=top_fields,
        )
        writer.writeheader()

        for row in rows:
            values = row.asDict()
            writer.writerow({
                field: values[field]
                for field in top_fields
            })


top_strength = (
    high_confidence
    .orderBy(
        F.col("ror_lower_95").desc(),
        F.col("pair_report_count").desc(),
    )
    .select(*top_fields)
    .limit(250)
    .collect()
)

top_support = (
    high_confidence
    .orderBy(
        F.col("pair_report_count").desc(),
        F.col("chi_square").desc(),
    )
    .select(*top_fields)
    .limit(250)
    .collect()
)

strength_path = os.path.join(
    LOCAL_OUTPUT,
    "top_ror_prr_signals_by_strength.csv",
)

support_path = os.path.join(
    LOCAL_OUTPUT,
    "top_ror_prr_signals_by_support.csv",
)

write_csv(top_strength, strength_path)
write_csv(top_support, support_path)

print(f"PAIR_COUNTS_PATH={PAIR_COUNTS}", flush=True)
print(f"SIGNALS_ALL_PATH={SIGNALS_ALL}", flush=True)
print(f"SIGNALS_HIGH_PATH={SIGNALS_HIGH}", flush=True)
print(f"LOCAL_SUMMARY={summary_path}", flush=True)
print(f"LOCAL_STRENGTH={strength_path}", flush=True)
print(f"LOCAL_SUPPORT={support_path}", flush=True)
print("SIGNAL_DETECTION_COMPLETED", flush=True)

spark.stop()
