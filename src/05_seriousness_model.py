#!/usr/bin/env python3
"""Train and evaluate a leakage-controlled Spark seriousness classifier."""

from __future__ import annotations

import argparse

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
)
from pyspark.ml.feature import Imputer, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession, functions as F

from faers_schema import s3a


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_analytics_v1",
    )
    parser.add_argument(
        "--output",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/results/seriousness_model_v1",
    )
    parser.add_argument(
        "--test-year",
        type=int,
        required=True,
        help="Use a complete final year for temporal holdout, such as 2025.",
    )
    parser.add_argument("--max-iter", type=int, default=50)
    parser.add_argument(
        "--mode", choices=["errorifexists", "overwrite"], default="errorifexists"
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("FAERS-05-Seriousness-Model").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    root = s3a(args.input).rstrip("/")
    output = s3a(args.output).rstrip("/")

    try:
        reports = spark.read.parquet(f"{root}/reports")
        drugs = spark.read.parquet(f"{root}/drugs")
        reactions = spark.read.parquet(f"{root}/reactions")

        drug_features = drugs.groupBy("report_id").agg(
            F.countDistinct("drug_name").alias("drug_count"),
            F.countDistinct(F.when(F.col("is_suspect") == 1, F.col("drug_name"))).alias(
                "suspect_drug_count"
            ),
        )
        reaction_features = reactions.groupBy("report_id").agg(
            F.countDistinct("reaction_term").alias("reaction_count")
        )

        data = (
            reports.filter(F.col("serious_label").isin(0, 1))
            .select(
                "report_id",
                F.col("serious_label").cast("double").alias("label"),
                "receipt_year",
                "receipt_month",
                "age_years",
                "patient_sex",
                "reporter_country",
                "reporter_qualification",
            )
            .join(drug_features, "report_id", "left")
            .join(reaction_features, "report_id", "left")
            .fillna(
                {
                    "patient_sex": "Unknown",
                    "reporter_country": "Unknown",
                    "reporter_qualification": "Unknown",
                    "drug_count": 0,
                    "suspect_drug_count": 0,
                    "reaction_count": 0,
                }
            )
        )

        train = data.filter(F.col("receipt_year") < args.test_year)
        test = data.filter(F.col("receipt_year") == args.test_year)
        train_count = train.count()
        test_count = test.count()
        if train_count == 0 or test_count == 0:
            raise RuntimeError(
                f"Temporal split is empty: train={train_count}, test={test_count}. "
                "Choose a complete test year present in the canonical data."
            )

        class_counts = {int(row["label"]): row["count"] for row in train.groupBy("label").count().collect()}
        positives = class_counts.get(1, 0)
        negatives = class_counts.get(0, 0)
        if positives == 0 or negatives == 0:
            raise RuntimeError("Training data must contain both seriousness classes.")
        total = positives + negatives
        positive_weight = total / (2.0 * positives)
        negative_weight = total / (2.0 * negatives)
        train = train.withColumn(
            "class_weight",
            F.when(F.col("label") == 1, positive_weight).otherwise(negative_weight),
        )

        categorical = ["patient_sex", "reporter_country", "reporter_qualification"]
        numeric = [
            "age_years",
            "receipt_month",
            "drug_count",
            "suspect_drug_count",
            "reaction_count",
        ]
        imputed = [f"{name}_imputed" for name in numeric]
        indexed = [f"{name}_index" for name in categorical]
        encoded = [f"{name}_encoded" for name in categorical]

        stages = [
            StringIndexer(inputCol=name, outputCol=index, handleInvalid="keep")
            for name, index in zip(categorical, indexed)
        ]
        stages.extend(
            [
                OneHotEncoder(inputCols=indexed, outputCols=encoded),
                Imputer(inputCols=numeric, outputCols=imputed),
                VectorAssembler(inputCols=imputed + encoded, outputCol="features"),
                LogisticRegression(
                    featuresCol="features",
                    labelCol="label",
                    weightCol="class_weight",
                    maxIter=args.max_iter,
                    regParam=0.05,
                    elasticNetParam=0.0,
                ),
            ]
        )

        model = Pipeline(stages=stages).fit(train)
        predictions = model.transform(test).cache()

        auroc = BinaryClassificationEvaluator(
            labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
        ).evaluate(predictions)
        auprc = BinaryClassificationEvaluator(
            labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR"
        ).evaluate(predictions)
        f1 = MulticlassClassificationEvaluator(
            labelCol="label", predictionCol="prediction", metricName="f1"
        ).evaluate(predictions)
        accuracy = MulticlassClassificationEvaluator(
            labelCol="label", predictionCol="prediction", metricName="accuracy"
        ).evaluate(predictions)
        positive_rate = test.agg(F.avg("label")).first()[0]
        majority_accuracy = max(positive_rate, 1.0 - positive_rate)

        metrics = spark.createDataFrame(
            [
                (
                    args.test_year,
                    train_count,
                    test_count,
                    float(auroc),
                    float(auprc),
                    float(f1),
                    float(accuracy),
                    float(positive_rate),
                    float(majority_accuracy),
                )
            ],
            [
                "test_year",
                "train_rows",
                "test_rows",
                "auroc",
                "auprc",
                "f1",
                "accuracy",
                "positive_rate_baseline_auprc",
                "majority_baseline_accuracy",
            ],
        )
        confusion = (
            predictions.groupBy("label", "prediction")
            .count()
            .orderBy("label", "prediction")
        )

        model_writer = model.write()
        if args.mode == "overwrite":
            model_writer = model_writer.overwrite()
        model_writer.save(f"{output}/pipeline_model")
        metrics.coalesce(1).write.mode(args.mode).option("header", "true").csv(
            f"{output}/metrics"
        )
        confusion.coalesce(1).write.mode(args.mode).option("header", "true").csv(
            f"{output}/confusion_matrix"
        )
        print("Seriousness model metrics:")
        metrics.show(truncate=False)
        print(
            "Outcome flags and reaction names were excluded from features to reduce target leakage."
        )
    finally:
        try:
            predictions.unpersist()
        except UnboundLocalError:
            pass
        spark.stop()


if __name__ == "__main__":
    main()

