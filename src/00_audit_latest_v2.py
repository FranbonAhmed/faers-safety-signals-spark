#!/usr/bin/env python3

from pyspark.sql import SparkSession, functions as F

ROOT = "s3a://YOUR_FAERS_INPUT_BUCKET/processed/faers_latest_v2"
TABLES = ("reports", "drugs", "reactions")

spark = SparkSession.builder.appName(
    "FAERS-V2-Table-Audit"
).getOrCreate()

spark.sparkContext.setLogLevel("WARN")


def choose(columns, *candidates):
    lookup = {name.lower(): name for name in columns}

    return next(
        (
            lookup[name.lower()]
            for name in candidates
            if name.lower() in lookup
        ),
        None,
    )


def missing(column):
    value = F.col(column)

    return F.sum(
        F.when(
            value.isNull()
            | (F.length(F.trim(value.cast("string"))) == 0),
            1,
        ).otherwise(0)
    )


try:
    for table in TABLES:
        path = f"{ROOT}/{table}"

        print("\n" + "=" * 72)
        print(f"TABLE={table}")
        print(f"PATH={path}")

        try:
            frame = spark.read.parquet(path)
        except Exception as error:
            print(f"READ_FAILED={type(error).__name__}: {error}")
            continue

        frame.printSchema()
        print("COLUMNS=" + ",".join(frame.columns))

        report_id = choose(
            frame.columns,
            "report_id",
            "safetyreportid",
        )

        expressions = [
            F.count(F.lit(1)).alias("row_count")
        ]

        if report_id:
            expressions += [
                F.countDistinct(report_id).alias(
                    "distinct_report_ids"
                ),
                missing(report_id).alias(
                    "missing_report_ids"
                ),
            ]

        if table == "reports":
            version = choose(
                frame.columns,
                "version_number",
                "safetyreportversion",
                "report_version",
            )

            receipt = choose(
                frame.columns,
                "receipt_date",
                "receiptdate",
            )

            if version:
                expressions += [
                    F.min(version).alias("minimum_version"),
                    F.max(version).alias("maximum_version"),
                ]

            if receipt:
                expressions += [
                    F.min(receipt).alias(
                        "minimum_receipt_date"
                    ),
                    F.max(receipt).alias(
                        "maximum_receipt_date"
                    ),
                ]

            flags = [
                choose(
                    frame.columns,
                    "death_flag",
                    "seriousnessdeath",
                ),
                choose(
                    frame.columns,
                    "hospitalization_flag",
                    "seriousnesshospitalization",
                ),
                choose(
                    frame.columns,
                    "life_threatening_flag",
                    "seriousnesslifethreatening",
                ),
                choose(
                    frame.columns,
                    "disability_flag",
                    "seriousnessdisabling",
                ),
            ]

            for flag in [name for name in flags if name]:
                expressions += [
                    missing(flag).alias(
                        f"missing_{flag}"
                    ),
                    F.sum(
                        F.when(
                            F.trim(
                                F.col(flag).cast("string")
                            ) == "1",
                            1,
                        ).otherwise(0)
                    ).alias(f"yes_{flag}"),
                ]

        if table == "drugs":
            route = choose(
                frame.columns,
                "administration_route",
                "drugadministrationroute",
                "route",
            )

            active = choose(
                frame.columns,
                "active_substance",
                "activesubstance",
            )

            drug = choose(
                frame.columns,
                "drug_name",
                "medicinalproduct",
            )

            if route:
                expressions.append(
                    missing(route).alias("missing_route")
                )

            if active:
                expressions.append(
                    missing(active).alias(
                        "missing_active_substance"
                    )
                )

            if drug:
                expressions += [
                    missing(drug).alias(
                        "missing_drug_name"
                    ),
                    F.countDistinct(drug).alias(
                        "distinct_drug_names"
                    ),
                ]

        if table == "reactions":
            reaction = choose(
                frame.columns,
                "reaction_term",
                "reactionmeddrapt",
            )

            if reaction:
                expressions += [
                    missing(reaction).alias(
                        "missing_reaction_term"
                    ),
                    F.countDistinct(reaction).alias(
                        "distinct_reaction_terms"
                    ),
                ]

        values = frame.agg(*expressions).first().asDict()

        print("METRICS")

        for key, value in values.items():
            print(f"{key}={value}")

        if table == "drugs":
            route = choose(
                frame.columns,
                "administration_route",
                "drugadministrationroute",
                "route",
            )

            if route:
                print("TOP_ROUTE_VALUES")

                (
                    frame.groupBy(
                        F.col(route).alias("route_value")
                    )
                    .count()
                    .orderBy(F.desc("count"))
                    .show(15, truncate=False)
                )

finally:
    spark.stop()
