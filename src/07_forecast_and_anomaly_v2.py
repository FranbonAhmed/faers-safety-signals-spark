import csv
import math
import os

from pyspark import StorageLevel
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


INPUT_PATH = (
    "s3a://YOUR_FAERS_INPUT_BUCKET/"
    "processed/faers_ml/features/drug_reaction_quarter"
)

OUTPUT_BASE = (
    "s3a://YOUR_FAERS_OUTPUT_BUCKET/"
    "faers-portfolio/final_v1/forecast"
)

LOCAL_OUTPUT = "outputs/ml"

MIN_HISTORY = 12
MIN_SUPPORT = 250

spark = (
    SparkSession.builder
    .appName("faers-forecast-anomaly-v2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir(
    OUTPUT_BASE + "/checkpoints"
)

os.makedirs(LOCAL_OUTPUT, exist_ok=True)

print(f"INPUT_PATH={INPUT_PATH}")
print(f"OUTPUT_BASE={OUTPUT_BASE}")
print(f"MIN_HISTORY={MIN_HISTORY}")
print(f"MIN_SUPPORT={MIN_SUPPORT}")

required_columns = [
    "drug_name",
    "reaction_name",
    "period",
    "year",
    "quarter",
    "label",
    "history_quarters",
    "lag_1",
    "lag_2",
    "lag_3",
    "lag_4",
    "lag_8",
    "lag_12",
    "rolling_mean_4",
    "rolling_mean_12",
    "seasonal_mean",
    "historical_mean",
    "historical_report_count",
]

df = spark.read.parquet(INPUT_PATH).select(*required_columns)

df = df.filter(
    (F.col("history_quarters") >= MIN_HISTORY)
    & (F.col("historical_report_count") >= MIN_SUPPORT)
)

df = (
    df.withColumn(
        "log_historical_count",
        F.log1p(F.col("historical_report_count").cast("double")),
    )
    .withColumn(
        "year_index",
        (F.col("year") - F.lit(2004)).cast("double"),
    )
    .withColumn(
        "quarter_sin",
        F.sin(
            F.lit(2.0 * math.pi)
            * (F.col("quarter") - F.lit(1.0))
            / F.lit(4.0)
        ),
    )
    .withColumn(
        "quarter_cos",
        F.cos(
            F.lit(2.0 * math.pi)
            * (F.col("quarter") - F.lit(1.0))
            / F.lit(4.0)
        ),
    )
    .withColumn(
        "log_label",
        F.log1p(F.col("label").cast("double")),
    )
)

features = [
    "lag_1",
    "lag_2",
    "lag_3",
    "lag_4",
    "lag_8",
    "lag_12",
    "rolling_mean_4",
    "rolling_mean_12",
    "seasonal_mean",
    "historical_mean",
    "log_historical_count",
    "history_quarters",
    "year_index",
    "quarter_sin",
    "quarter_cos",
]

df = df.fillna({column: 0.0 for column in features})

df = (
    df.withColumn(
        "baseline_lag1",
        F.greatest(F.col("lag_1").cast("double"), F.lit(0.0)),
    )
    .withColumn(
        "baseline_seasonal",
        F.greatest(
            F.coalesce(
                F.col("seasonal_mean"),
                F.col("lag_4"),
                F.col("rolling_mean_4"),
                F.col("lag_1"),
                F.lit(0.0),
            ),
            F.lit(0.0),
        ),
    )
    .withColumn(
        "baseline_rolling4",
        F.greatest(
            F.col("rolling_mean_4").cast("double"),
            F.lit(0.0),
        ),
    )
)

assembler = VectorAssembler(
    inputCols=features,
    outputCol="features",
    handleInvalid="keep",
)

modeling = (
    assembler.transform(df)
    .repartition(100)
    .persist(StorageLevel.MEMORY_AND_DISK)
)

eligible_count = modeling.count()
print(f"ELIGIBLE_ROWS={eligible_count}")

train = modeling.filter(F.col("year") <= 2023)
validation = modeling.filter(F.col("year") == 2024)
test = modeling.filter(F.col("year") == 2025)

train_count = train.count()
validation_count = validation.count()
test_count = test.count()

print(f"TRAIN_ROWS={train_count}")
print(f"VALIDATION_ROWS={validation_count}")
print(f"TEST_ROWS={test_count}")

if train_count == 0 or validation_count == 0 or test_count == 0:
    raise RuntimeError("One or more time-based splits are empty.")

gbt = GBTRegressor(
    featuresCol="features",
    labelCol="log_label",
    predictionCol="prediction_log",
    lossType="squared",
    maxIter=35,
    maxDepth=5,
    maxBins=64,
    stepSize=0.05,
    subsamplingRate=0.8,
    seed=6450,
)

print("Training GBT forecasting model.")
model = gbt.fit(train)

prediction_columns = {
    "GBT_LOG": "prediction_count",
    "LAG1": "baseline_lag1",
    "SEASONAL": "baseline_seasonal",
    "ROLLING4": "baseline_rolling4",
}


def add_predictions(dataset):
    return (
        model.transform(dataset)
        .withColumn(
            "prediction_count",
            F.greatest(
                F.exp(F.col("prediction_log")) - F.lit(1.0),
                F.lit(0.0),
            ),
        )
    )


validation_predictions = add_predictions(validation)
test_predictions = add_predictions(test)


def calculate_metrics(dataset, split_name):
    expressions = [
        F.count("*").alias("n"),
        F.sum(F.col("label").cast("double")).alias("sum_y"),
        F.sum(
            F.pow(F.col("label").cast("double"), 2)
        ).alias("sum_y2"),
    ]

    for model_name, prediction_column in prediction_columns.items():
        error = (
            F.col("label").cast("double")
            - F.col(prediction_column)
        )

        expressions.extend([
            F.avg(F.abs(error)).alias(f"{model_name}_mae"),
            F.sum(F.pow(error, 2)).alias(f"{model_name}_sse"),
        ])

    result = dataset.agg(*expressions).first().asDict()

    n = int(result["n"])
    sum_y = float(result["sum_y"])
    sum_y2 = float(result["sum_y2"])
    sst = sum_y2 - ((sum_y * sum_y) / n)

    rows = []

    for model_name in prediction_columns:
        mae = float(result[f"{model_name}_mae"])
        sse = float(result[f"{model_name}_sse"])
        rmse = math.sqrt(sse / n)
        r2 = 1.0 - (sse / sst) if sst > 0 else float("nan")

        rows.append({
            "split": split_name,
            "model": model_name,
            "n": n,
            "mae": mae,
            "rmse": rmse,
            "r2": r2,
        })

    return rows


metrics = []
metrics.extend(
    calculate_metrics(validation_predictions, "validation_2024")
)
metrics.extend(
    calculate_metrics(test_predictions, "test_2025")
)

for row in metrics:
    print(
        "METRIC|"
        f"split={row['split']}|"
        f"model={row['model']}|"
        f"n={row['n']}|"
        f"mae={row['mae']:.6f}|"
        f"rmse={row['rmse']:.6f}|"
        f"r2={row['r2']:.6f}"
    )

validation_metrics = [
    row for row in metrics
    if row["split"] == "validation_2024"
]

chosen_result = min(
    validation_metrics,
    key=lambda row: row["mae"],
)

chosen_model = chosen_result["model"]
chosen_prediction_column = prediction_columns[chosen_model]

print(f"CHOSEN_MODEL={chosen_model}")
print(
    f"CHOSEN_VALIDATION_MAE={chosen_result['mae']:.6f}"
)

all_predictions = validation_predictions.unionByName(
    test_predictions
)

scored = (
    all_predictions
    .withColumn(
        "chosen_prediction",
        F.col(chosen_prediction_column),
    )
    .withColumn(
        "residual",
        F.col("label").cast("double")
        - F.col("chosen_prediction"),
    )
    .withColumn(
        "reporting_ratio",
        (
            F.col("label").cast("double") + F.lit(1.0)
        ) / (
            F.col("chosen_prediction") + F.lit(1.0)
        ),
    )
    .withColumn(
        "anomaly_score",
        F.col("residual")
        / F.sqrt(F.col("chosen_prediction") + F.lit(1.0)),
    )
)

prediction_output_columns = [
    "drug_name",
    "reaction_name",
    "period",
    "year",
    "quarter",
    "label",
    "chosen_prediction",
    "prediction_count",
    "baseline_lag1",
    "baseline_seasonal",
    "baseline_rolling4",
    "residual",
    "reporting_ratio",
    "anomaly_score",
]

(
    scored.select(*prediction_output_columns)
    .write
    .mode("overwrite")
    .parquet(OUTPUT_BASE + "/predictions_2024_2025")
)

anomaly_candidates = scored.filter(
    (F.col("label") >= 10)
    & (F.col("residual") > 0)
)

rank_window = Window.partitionBy("year").orderBy(
    F.col("anomaly_score").desc(),
    F.col("label").desc(),
)

ranked_anomalies = (
    anomaly_candidates
    .withColumn(
        "anomaly_rank",
        F.row_number().over(rank_window),
    )
    .filter(F.col("anomaly_rank") <= 500)
    .select(
        "anomaly_rank",
        *prediction_output_columns,
    )
)

(
    ranked_anomalies
    .write
    .mode("overwrite")
    .parquet(OUTPUT_BASE + "/top_anomalies")
)

metric_schema = [
    "split",
    "model",
    "n",
    "mae",
    "rmse",
    "r2",
]

metric_tuples = [
    tuple(row[column] for column in metric_schema)
    for row in metrics
]

def sql_double(value):
    number = float(value)
    if math.isnan(number):
        return "CAST('NaN' AS DOUBLE)"
    return f"CAST({number!r} AS DOUBLE)"


metric_sql_rows = []

for row in metrics:
    safe_split = row["split"].replace("'", "''")
    safe_model = row["model"].replace("'", "''")

    metric_sql_rows.append(
        "SELECT "
        f"'{safe_split}' AS split, "
        f"'{safe_model}' AS model, "
        f"CAST({int(row['n'])} AS BIGINT) AS n, "
        f"{sql_double(row['mae'])} AS mae, "
        f"{sql_double(row['rmse'])} AS rmse, "
        f"{sql_double(row['r2'])} AS r2"
    )

metrics_df = spark.sql(
    " UNION ALL ".join(metric_sql_rows)
)

(
    metrics_df.coalesce(1)
    .write
    .mode("overwrite")
    .option("header", True)
    .csv(OUTPUT_BASE + "/metrics")
)

with open(
    os.path.join(LOCAL_OUTPUT, "forecast_metrics.csv"),
    "w",
    newline="",
    encoding="utf-8",
) as handle:
    writer = csv.DictWriter(handle, fieldnames=metric_schema)
    writer.writeheader()
    writer.writerows(metrics)

local_anomalies = (
    ranked_anomalies
    .orderBy("year", "anomaly_rank")
    .collect()
)

if local_anomalies:
    anomaly_fields = list(local_anomalies[0].asDict().keys())

    with open(
        os.path.join(
            LOCAL_OUTPUT,
            "forecast_anomalies_top500_by_year.csv",
        ),
        "w",
        newline="",
        encoding="utf-8",
    ) as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=anomaly_fields,
        )
        writer.writeheader()

        for row in local_anomalies:
            writer.writerow(row.asDict())

importance_rows = [
    {
        "feature": feature,
        "importance": float(importance),
    }
    for feature, importance in zip(
        features,
        model.featureImportances.toArray(),
    )
]

importance_rows.sort(
    key=lambda row: row["importance"],
    reverse=True,
)

with open(
    os.path.join(LOCAL_OUTPUT, "feature_importance.csv"),
    "w",
    newline="",
    encoding="utf-8",
) as handle:
    writer = csv.DictWriter(
        handle,
        fieldnames=["feature", "importance"],
    )
    writer.writeheader()
    writer.writerows(importance_rows)

try:
    model.write().overwrite().save(
        OUTPUT_BASE + "/gbt_model"
    )
    print("MODEL_SAVED=YES")
except Exception as error:
    print(f"MODEL_SAVED=NO")
    print(f"MODEL_SAVE_WARNING={error}")

print(
    "LOCAL_METRICS="
    + os.path.join(LOCAL_OUTPUT, "forecast_metrics.csv")
)
print(
    "LOCAL_ANOMALIES="
    + os.path.join(
        LOCAL_OUTPUT,
        "forecast_anomalies_top500_by_year.csv",
    )
)
print(
    "LOCAL_IMPORTANCE="
    + os.path.join(LOCAL_OUTPUT, "feature_importance.csv")
)
print("FORECAST_PIPELINE_COMPLETED")

modeling.unpersist()
spark.stop()
