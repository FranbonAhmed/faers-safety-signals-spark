#!/usr/bin/env python3
"""Small distributed-compute and S3 read test for the FAERS Spark cluster."""

from pyspark.sql import SparkSession, functions as F


spark = SparkSession.builder.appName("FAERS-Cluster-Smoke-Test").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

try:
    print(f"Spark master: {spark.sparkContext.master}")
    print(f"Spark version: {spark.version}")

    executor_infos = spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()
    executor_addresses = [f"{info.host()}:{info.port()}" for info in executor_infos]
    print(f"Executor/driver endpoints: {executor_addresses}")

    result = (
        spark.range(0, 10_000_000, numPartitions=32)
        .agg(F.sum("id").alias("sum_0_to_9999999"))
        .first()[0]
    )
    expected = 9_999_999 * 10_000_000 // 2
    if result != expected:
        raise RuntimeError(f"Distributed calculation mismatch: {result} != {expected}")
    print(f"Distributed calculation passed: {result}")

    root = "s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_full"
    sample = (
        spark.read.option("basePath", root)
        .parquet(f"{root}/year=2004/quarter=*/*.parquet")
        .select("safetyreportid", "safetyreportversion", "receiptdate", "year", "quarter")
        .limit(5)
    )
    sample.show(truncate=False)
    print("S3A Parquet read passed.")
finally:
    spark.stop()

