from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PATH = (
    "s3a://YOUR_FAERS_INPUT_BUCKET/"
    "processed/faers_ml/features/drug_reaction_quarter"
)

spark = (
    SparkSession.builder
    .appName("faers-model-readiness-audit")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(PATH).select(
    "drug_name",
    "reaction_name",
    "period",
    "year",
    "quarter",
    "label",
    "history_quarters",
    "historical_report_count",
)

pair_key = F.concat_ws(
    "|||",
    F.col("drug_name"),
    F.col("reaction_name"),
)

expressions = [
    F.count("*").alias("TOTAL_ROWS"),
    F.sum(
        F.when(F.col("label") == 0, 1).otherwise(0)
    ).alias("ZERO_LABEL_ROWS"),
    F.sum(
        F.when(F.col("label") > 0, 1).otherwise(0)
    ).alias("POSITIVE_LABEL_ROWS"),
    F.sum("label").alias("LABEL_SUM"),
    F.min("label").alias("LABEL_MIN"),
    F.max("label").alias("LABEL_MAX"),
    F.avg("label").alias("LABEL_MEAN"),
    F.min("period").alias("MIN_PERIOD"),
    F.max("period").alias("MAX_PERIOD"),
    F.approx_count_distinct(
        "drug_name", rsd=0.02
    ).alias("APPROX_DISTINCT_DRUGS"),
    F.approx_count_distinct(
        "reaction_name", rsd=0.02
    ).alias("APPROX_DISTINCT_REACTIONS"),
    F.approx_count_distinct(
        pair_key, rsd=0.02
    ).alias("APPROX_DISTINCT_PAIRS"),
    F.sum(
        F.when(F.col("year") == 2025, 1).otherwise(0)
    ).alias("TEST_2025_ROWS"),
]

thresholds = [10, 25, 50, 100, 250, 500, 1000]

for threshold in thresholds:
    eligible = (
        (F.col("history_quarters") >= 12)
        & (F.col("historical_report_count") >= threshold)
    )

    expressions.extend([
        F.sum(
            F.when(eligible, 1).otherwise(0)
        ).alias(f"ROWS_HISTORY12_SUPPORT_{threshold}"),

        F.sum(
            F.when(
                eligible & (F.col("year") == 2025),
                1
            ).otherwise(0)
        ).alias(f"TEST_ROWS_SUPPORT_{threshold}"),

        F.sum(
            F.when(
                eligible & (F.col("year") == 2025)
                & (F.col("label") > 0),
                1
            ).otherwise(0)
        ).alias(f"TEST_POSITIVE_SUPPORT_{threshold}"),
    ])

print("Starting one full scan of the 411-million-row feature table.")
print("The terminal may show no new text while Spark is scanning.")

metrics = df.agg(*expressions).first().asDict()

for name, value in metrics.items():
    print(f"{name}={value}")

print("MODEL_READINESS_AUDIT_COMPLETED")

spark.stop()
