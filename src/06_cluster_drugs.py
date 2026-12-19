#!/usr/bin/env python3
"""Cluster drugs by normalized reaction-reporting profiles with Spark ML."""

from __future__ import annotations

import argparse

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession, Window, functions as F

from faers_schema import s3a


def path_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    return bool(filesystem.exists(hadoop_path))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_analytics_v1",
    )
    parser.add_argument(
        "--output",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/results/drug_clusters_v1",
    )
    parser.add_argument("--clusters", type=int, default=8)
    parser.add_argument("--top-reactions", type=int, default=50)
    parser.add_argument("--min-drug-reports", type=int, default=100)
    parser.add_argument(
        "--mode", choices=["errorifexists", "overwrite"], default="errorifexists"
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("FAERS-06-Drug-Clustering").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    root = s3a(args.input).rstrip("/")
    output = s3a(args.output).rstrip("/")

    try:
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
            pairs = drugs.join(reactions, "report_id", "inner").dropDuplicates()

        drug_totals = drugs.groupBy("drug_name").agg(
            F.count("*").alias("drug_reports")
        ).filter(F.col("drug_reports") >= args.min_drug_reports)
        reaction_totals = (
            reactions.groupBy("reaction_term")
            .agg(F.count("*").alias("reaction_reports"))
            .orderBy(F.desc("reaction_reports"), "reaction_term")
            .limit(args.top_reactions)
            .withColumn(
                "reaction_number",
                F.row_number().over(Window.orderBy(F.desc("reaction_reports"), "reaction_term")),
            )
            .withColumn("reaction_feature", F.concat(F.lit("r"), F.col("reaction_number")))
        )
        mapping = reaction_totals.select(
            "reaction_feature", "reaction_term", "reaction_reports"
        )

        counts = (
            pairs.join(drug_totals, "drug_name")
            .join(mapping, "reaction_term")
            .groupBy("drug_name", "drug_reports", "reaction_feature")
            .agg(F.countDistinct("report_id").alias("pair_reports"))
            .withColumn("reaction_share", F.col("pair_reports") / F.col("drug_reports"))
        )

        feature_names = [row["reaction_feature"] for row in mapping.orderBy("reaction_feature").collect()]
        if len(feature_names) < 2:
            raise RuntimeError("Too few reaction features remain for clustering.")
        wide = (
            counts.groupBy("drug_name", "drug_reports")
            .pivot("reaction_feature", feature_names)
            .agg(F.first("reaction_share"))
            .fillna(0.0)
        )
        if wide.count() < args.clusters:
            raise RuntimeError("Fewer eligible drugs than requested clusters.")

        assembled = VectorAssembler(inputCols=feature_names, outputCol="raw_features").transform(wide)
        scaler = StandardScaler(
            inputCol="raw_features", outputCol="features", withMean=True, withStd=True
        ).fit(assembled)
        scaled = scaler.transform(assembled)
        model = KMeans(
            k=args.clusters, seed=6450, featuresCol="features", predictionCol="cluster"
        ).fit(scaled)
        assignments = model.transform(scaled).select(
            "drug_name", "drug_reports", "cluster"
        )
        silhouette = ClusteringEvaluator(
            featuresCol="features", predictionCol="cluster", metricName="silhouette"
        ).evaluate(model.transform(scaled))
        metrics = spark.createDataFrame(
            [(args.clusters, args.top_reactions, args.min_drug_reports, float(silhouette))],
            ["clusters", "reaction_features", "minimum_drug_reports", "silhouette"],
        )

        assignments.coalesce(1).write.mode(args.mode).option("header", "true").csv(
            f"{output}/assignments"
        )
        mapping.coalesce(1).write.mode(args.mode).option("header", "true").csv(
            f"{output}/reaction_feature_map"
        )
        metrics.coalesce(1).write.mode(args.mode).option("header", "true").csv(
            f"{output}/metrics"
        )
        model_writer = model.write()
        if args.mode == "overwrite":
            model_writer = model_writer.overwrite()
        model_writer.save(f"{output}/kmeans_model")
        print(f"Clustering completed; silhouette={silhouette:.4f}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

