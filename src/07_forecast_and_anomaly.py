#!/usr/bin/env python3
"""Forecast next-quarter drug report volume and flag unusual quarterly increases."""

from __future__ import annotations

import argparse

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import SparkSession, Window, functions as F

from faers_schema import s3a


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_analytics_v1",
    )
    parser.add_argument(
        "--output",
        default="s3a://YOUR_FAERS_INPUT_BUCKET/results/forecast_anomaly_v1",
    )
    parser.add_argument("--minimum-periods", type=int, default=20)
    parser.add_argument("--minimum-total-reports", type=int, default=500)
    parser.add_argument("--test-periods", type=int, default=4)
    parser.add_argument("--anomaly-z", type=float, default=3.0)
    parser.add_argument(
        "--max-year",
        type=int,
        default=None,
        help="Exclude later partial years, for example --max-year 2025.",
    )
    parser.add_argument(
        "--mode", choices=["errorifexists", "overwrite"], default="errorifexists"
    )
    args = parser.parse_args()

    spark = SparkSession.builder.appName("FAERS-07-Forecast-Anomaly").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    root = s3a(args.input).rstrip("/")
    output = s3a(args.output).rstrip("/")

    try:
        drugs = (
            spark.read.parquet(f"{root}/drugs")
            .filter(F.col("is_suspect") == 1)
            .filter(F.col("receipt_year").isNotNull())
            .select("report_id", "drug_name")
            .dropDuplicates()
        )
        reports = spark.read.parquet(f"{root}/reports").select(
            "report_id", "receipt_year", "receipt_quarter"
        )
        if args.max_year is not None:
            reports = reports.filter(F.col("receipt_year") <= F.lit(args.max_year))
        quarterly = (
            drugs.join(reports, "report_id", "inner")
            .filter(
                F.col("receipt_year").isNotNull()
                & F.col("receipt_quarter").isNotNull()
            )
            .withColumn(
                "period_index",
                F.col("receipt_year") * F.lit(4) + F.col("receipt_quarter") - 1,
            )
            .groupBy("drug_name", "period_index")
            .agg(F.countDistinct("report_id").alias("reports"))
        )

        min_period, max_period = quarterly.agg(
            F.min("period_index"), F.max("period_index")
        ).first()
        if min_period is None or max_period is None:
            raise RuntimeError("No quarterly data is available.")
        available_periods = max_period - min_period + 1
        if available_periods < args.minimum_periods:
            raise RuntimeError(
                f"Only {available_periods} quarters are available; at least "
                f"{args.minimum_periods} are required. Load more historical years or "
                "remove the forecasting question instead of reporting an unstable model."
            )

        eligible = (
            quarterly.groupBy("drug_name")
            .agg(
                F.countDistinct("period_index").alias("observed_periods"),
                F.sum("reports").alias("total_reports"),
            )
            .filter(
                (F.col("observed_periods") >= args.minimum_periods)
                & (F.col("total_reports") >= args.minimum_total_reports)
            )
            .select("drug_name")
        )
        if eligible.limit(1).count() == 0:
            raise RuntimeError("No drugs meet the history and volume thresholds.")

        periods = spark.range(min_period, max_period + 1).select(
            F.col("id").cast("long").alias("period_index")
        )
        grid = (
            eligible.crossJoin(periods)
            .join(quarterly, ["drug_name", "period_index"], "left")
            .fillna({"reports": 0})
        )
        future = eligible.withColumn("period_index", F.lit(max_period + 1).cast("long")).withColumn(
            "reports", F.lit(None).cast("long")
        )
        history_and_future = grid.unionByName(future)

        ordered = Window.partitionBy("drug_name").orderBy("period_index")
        previous_four = ordered.rowsBetween(-4, -1)
        previous_eight = ordered.rowsBetween(-8, -1)
        features = (
            history_and_future.withColumn("lag_1", F.lag("reports", 1).over(ordered))
            .withColumn("lag_4", F.lag("reports", 4).over(ordered))
            .withColumn("rolling_mean_4", F.avg("reports").over(previous_four))
            .withColumn("rolling_mean_8", F.avg("reports").over(previous_eight))
            .withColumn("rolling_std_8", F.stddev_samp("reports").over(previous_eight))
            .withColumn("quarter_number", F.pmod("period_index", F.lit(4)) + 1)
            .withColumn("year", F.floor(F.col("period_index") / F.lit(4)).cast("int"))
            .filter(
                F.col("lag_1").isNotNull()
                & F.col("lag_4").isNotNull()
                & F.col("rolling_mean_4").isNotNull()
            )
        )

        assembler = VectorAssembler(
            inputCols=["lag_1", "lag_4", "rolling_mean_4", "quarter_number"],
            outputCol="features",
        )
        model_data = assembler.transform(features)
        cutoff = max_period - args.test_periods + 1
        train = model_data.filter(
            (F.col("period_index") < cutoff) & F.col("reports").isNotNull()
        ).withColumnRenamed("reports", "label")
        test = model_data.filter(
            (F.col("period_index") >= cutoff)
            & (F.col("period_index") <= max_period)
            & F.col("reports").isNotNull()
        ).withColumnRenamed("reports", "label")

        if train.limit(1).count() == 0 or test.limit(1).count() == 0:
            raise RuntimeError("The temporal train/test split is empty.")

        model = GBTRegressor(
            featuresCol="features", labelCol="label", predictionCol="prediction", seed=6450
        ).fit(train)
        predictions = model.transform(test)
        rmse = RegressionEvaluator(
            labelCol="label", predictionCol="prediction", metricName="rmse"
        ).evaluate(predictions)
        mae = RegressionEvaluator(
            labelCol="label", predictionCol="prediction", metricName="mae"
        ).evaluate(predictions)
        baseline_rmse = RegressionEvaluator(
            labelCol="label", predictionCol="lag_1", metricName="rmse"
        ).evaluate(predictions)
        baseline_mae = RegressionEvaluator(
            labelCol="label", predictionCol="lag_1", metricName="mae"
        ).evaluate(predictions)

        next_quarter = model.transform(
            model_data.filter(F.col("period_index") == max_period + 1)
        ).select("drug_name", "year", "quarter_number", "prediction")

        anomalies = (
            features.filter(F.col("reports").isNotNull())
            .withColumn(
                "z_score",
                (F.col("reports") - F.col("rolling_mean_8")) / F.col("rolling_std_8"),
            )
            .filter(
                F.col("rolling_std_8").isNotNull()
                & (F.col("rolling_std_8") > 0)
                & (F.col("z_score") >= args.anomaly_z)
            )
            .select(
                "drug_name",
                "year",
                "quarter_number",
                "reports",
                "rolling_mean_8",
                "z_score",
            )
            .orderBy(F.desc("z_score"), F.desc("reports"))
        )

        metrics = spark.createDataFrame(
            [
                (
                    args.max_year,
                    available_periods,
                    args.test_periods,
                    float(rmse),
                    float(mae),
                    float(baseline_rmse),
                    float(baseline_mae),
                )
            ],
            [
                "maximum_year_used",
                "available_quarters",
                "test_quarters",
                "model_rmse",
                "model_mae",
                "lag1_baseline_rmse",
                "lag1_baseline_mae",
            ],
        )

        predictions.select(
            "drug_name", "year", "quarter_number", "label", "prediction", "lag_1"
        ).write.mode(args.mode).parquet(f"{output}/test_predictions")
        next_quarter.coalesce(1).write.mode(args.mode).option("header", "true").csv(
            f"{output}/next_quarter_forecast"
        )
        anomalies.coalesce(1).write.mode(args.mode).option("header", "true").csv(
            f"{output}/anomalies"
        )
        metrics.coalesce(1).write.mode(args.mode).option("header", "true").csv(
            f"{output}/metrics"
        )
        model_writer = model.write()
        if args.mode == "overwrite":
            model_writer = model_writer.overwrite()
        model_writer.save(f"{output}/gbt_model")
        metrics.show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

