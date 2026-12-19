import argparse
import csv
import os
import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


OUTPUT_BASE = (
    "s3a://YOUR_FAERS_OUTPUT_BUCKET/"
    "faers-portfolio/final_v1/signals"
)

DRUG_STAGE = OUTPUT_BASE + "/stage/suspect_drug_reports"
REACTION_STAGE = OUTPUT_BASE + "/stage/reaction_reports"
DRUG_TOTALS = OUTPUT_BASE + "/marginals/drug_totals"
REACTION_TOTALS = OUTPUT_BASE + "/marginals/reaction_totals"
PARTIAL_BASE = OUTPUT_BASE + "/pairs/partial_pair_counts"

MIN_DRUG_REPORTS = 100
MIN_REACTION_REPORTS = 100
TOTAL_BUCKETS = 64

PROGRESS_FILE = (
    "outputs/statistical_analysis/"
    "pair_count_bucket_progress.csv"
)

parser = argparse.ArgumentParser()

parser.add_argument(
    "--start-bucket",
    type=int,
    default=0,
)

parser.add_argument(
    "--end-bucket",
    type=int,
    default=63,
)

parser.add_argument(
    "--force",
    action="store_true",
)

args = parser.parse_args()

if not 0 <= args.start_bucket <= args.end_bucket < TOTAL_BUCKETS:
    raise ValueError("Bucket range must be between 0 and 63.")

spark = (
    SparkSession.builder
    .appName("faers-build-partial-pair-counts")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

os.makedirs(
    os.path.dirname(PROGRESS_FILE),
    exist_ok=True,
)

hadoop_path = spark._jvm.org.apache.hadoop.fs.Path
filesystem = hadoop_path(PARTIAL_BASE).getFileSystem(
    spark._jsc.hadoopConfiguration()
)


def success_exists(path):
    return filesystem.exists(
        hadoop_path(path + "/_SUCCESS")
    )


print("Reading marginal count tables.", flush=True)

eligible_drugs = (
    spark.read.parquet(DRUG_TOTALS)
    .filter(
        F.col("drug_report_count")
        >= MIN_DRUG_REPORTS
    )
    .select("drug_name")
    .persist(StorageLevel.MEMORY_AND_DISK)
)

eligible_reactions = (
    spark.read.parquet(REACTION_TOTALS)
    .filter(
        F.col("reaction_report_count")
        >= MIN_REACTION_REPORTS
    )
    .select("reaction_name")
    .persist(StorageLevel.MEMORY_AND_DISK)
)

eligible_drug_count = eligible_drugs.count()
eligible_reaction_count = eligible_reactions.count()

print(
    f"ELIGIBLE_DRUGS={eligible_drug_count}",
    flush=True,
)

print(
    f"ELIGIBLE_REACTIONS={eligible_reaction_count}",
    flush=True,
)

all_drugs = spark.read.parquet(DRUG_STAGE)
all_reactions = spark.read.parquet(REACTION_STAGE)

progress_exists = os.path.exists(PROGRESS_FILE)

with open(
    PROGRESS_FILE,
    "a",
    newline="",
    encoding="utf-8",
) as progress_handle:
    progress_writer = csv.DictWriter(
        progress_handle,
        fieldnames=[
            "report_bucket",
            "unique_pairs",
            "pair_report_occurrences",
            "elapsed_seconds",
            "output_path",
        ],
    )

    if not progress_exists:
        progress_writer.writeheader()
        progress_handle.flush()

    for bucket in range(
        args.start_bucket,
        args.end_bucket + 1,
    ):
        output_path = (
            f"{PARTIAL_BASE}/report_bucket={bucket}"
        )

        if success_exists(output_path) and not args.force:
            print(
                f"BUCKET_SKIP={bucket}|reason=already_complete",
                flush=True,
            )
            continue

        started = time.time()

        print(
            f"BUCKET_START={bucket}",
            flush=True,
        )

        bucket_drugs = (
            all_drugs
            .filter(F.col("report_bucket") == bucket)
            .join(
                F.broadcast(eligible_drugs),
                on="drug_name",
                how="inner",
            )
            .select(
                "safetyreportid",
                "safetyreportversion",
                "drug_name",
            )
        )

        bucket_reactions = (
            all_reactions
            .filter(F.col("report_bucket") == bucket)
            .join(
                F.broadcast(eligible_reactions),
                on="reaction_name",
                how="inner",
            )
            .select(
                "safetyreportid",
                "safetyreportversion",
                "reaction_name",
            )
        )

        pair_counts = (
            bucket_drugs
            .join(
                bucket_reactions,
                on=[
                    "safetyreportid",
                    "safetyreportversion",
                ],
                how="inner",
            )
            .groupBy(
                "drug_name",
                "reaction_name",
            )
            .agg(
                F.count("*").alias(
                    "pair_report_count"
                )
            )
            .persist(StorageLevel.MEMORY_AND_DISK)
        )

        statistics = pair_counts.agg(
            F.count("*").alias("unique_pairs"),
            F.sum("pair_report_count").alias(
                "pair_report_occurrences"
            ),
        ).first()

        unique_pairs = int(
            statistics["unique_pairs"] or 0
        )

        occurrences = int(
            statistics["pair_report_occurrences"] or 0
        )

        (
            pair_counts
            .coalesce(8)
            .write
            .mode("overwrite")
            .parquet(output_path)
        )

        pair_counts.unpersist()
        spark.catalog.clearCache()

        elapsed = time.time() - started

        progress_writer.writerow({
            "report_bucket": bucket,
            "unique_pairs": unique_pairs,
            "pair_report_occurrences": occurrences,
            "elapsed_seconds": round(elapsed, 2),
            "output_path": output_path,
        })

        progress_handle.flush()

        print(
            "BUCKET_DONE="
            f"{bucket}|"
            f"unique_pairs={unique_pairs}|"
            f"occurrences={occurrences}|"
            f"seconds={elapsed:.2f}",
            flush=True,
        )

completed_buckets = sum(
    success_exists(
        f"{PARTIAL_BASE}/report_bucket={bucket}"
    )
    for bucket in range(TOTAL_BUCKETS)
)

print(
    f"COMPLETED_BUCKETS={completed_buckets}/{TOTAL_BUCKETS}",
    flush=True,
)

if completed_buckets == TOTAL_BUCKETS:
    print(
        "PARTIAL_PAIR_BUILD_COMPLETED",
        flush=True,
    )
else:
    print(
        "PARTIAL_PAIR_BUILD_INCOMPLETE",
        flush=True,
    )

eligible_drugs.unpersist()
eligible_reactions.unpersist()

spark.stop()
