from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PATH = (
    "s3a://YOUR_FAERS_INPUT_BUCKET/"
    "processed/faers_ml/features/drug_reaction_quarter"
)

spark = (
    SparkSession.builder
    .appName("audit-faers-ml-features")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print(f"PATH={PATH}")

df = spark.read.parquet(PATH)

print("COLUMNS=" + ",".join(df.columns))
print("SCHEMA=" + df.schema.simpleString())
print(f"INPUT_FILES={len(df.inputFiles())}")
print(f"PARTITIONS={df.rdd.getNumPartitions()}")

row_count = df.count()
print(f"ROW_COUNT={row_count}")

null_expressions = [
    F.sum(
        F.when(F.col(column).isNull(), F.lit(1)).otherwise(F.lit(0))
    ).alias(column)
    for column in df.columns
]

null_counts = df.agg(*null_expressions).first().asDict()
print("NULL_COUNTS=" + str(null_counts))

identity_candidates = [
    "drug",
    "drug_name",
    "normalized_drug",
    "normalized_drug_name",
    "medicinalproduct",
    "reaction",
    "reaction_term",
    "reactionmeddrapt",
]

for column in identity_candidates:
    if column in df.columns:
        result = df.agg(
            F.approx_count_distinct(F.col(column)).alias("n")
        ).first()["n"]
        print(f"APPROX_DISTINCT_{column.upper()}={result}")

range_candidates = [
    "year",
    "quarter",
    "year_quarter",
    "report_count",
    "count",
    "pair_count",
]

for column in range_candidates:
    if column in df.columns:
        row = df.agg(
            F.min(F.col(column)).alias("minimum"),
            F.max(F.col(column)).alias("maximum"),
        ).first()
        print(f"MIN_{column.upper()}={row['minimum']}")
        print(f"MAX_{column.upper()}={row['maximum']}")

print("SAMPLE_ROWS")
df.show(10, truncate=80, vertical=True)

print("ML_FEATURE_AUDIT_COMPLETED")
spark.stop()
