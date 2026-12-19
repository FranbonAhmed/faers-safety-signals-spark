"""Shared schemas and Spark expressions for the FAERS portfolio pipeline."""

from __future__ import annotations

from pyspark.sql import Column, functions as F, types as T


OPENFDA_TYPE = T.StructType(
    [
        T.StructField("generic_name", T.ArrayType(T.StringType())),
        T.StructField("brand_name", T.ArrayType(T.StringType())),
        T.StructField("substance_name", T.ArrayType(T.StringType())),
    ]
)

DRUG_TYPE = T.StructType(
    [
        T.StructField("medicinalproduct", T.StringType()),
        T.StructField("drugcharacterization", T.StringType()),
        T.StructField("drugindication", T.StringType()),
        T.StructField("route", T.StringType()),
        T.StructField(
            "activesubstance",
            T.StructType([T.StructField("activesubstancename", T.StringType())]),
        ),
        T.StructField("openfda", OPENFDA_TYPE),
    ]
)

REACTION_TYPE = T.StructType(
    [
        T.StructField("reactionmeddrapt", T.StringType()),
        T.StructField("reactionoutcome", T.StringType()),
    ]
)

PATIENT_TYPE = T.StructType(
    [
        T.StructField("patientsex", T.StringType()),
        T.StructField("patientonsetage", T.StringType()),
        T.StructField("patientonsetageunit", T.StringType()),
        T.StructField("patientweight", T.StringType()),
        T.StructField("drug", T.ArrayType(DRUG_TYPE)),
        T.StructField("reaction", T.ArrayType(REACTION_TYPE)),
    ]
)

REPORT_JSON_SCHEMA = T.StructType(
    [
        T.StructField("seriousnessdeath", T.StringType()),
        T.StructField("seriousnesshospitalization", T.StringType()),
        T.StructField("seriousnesslifethreatening", T.StringType()),
        T.StructField("seriousnessdisabling", T.StringType()),
        T.StructField("seriousnesscongenitalanomali", T.StringType()),
        T.StructField("seriousnessother", T.StringType()),
        T.StructField("receivecountry", T.StringType()),
        T.StructField(
            "primarysource",
            T.StructType(
                [
                    T.StructField("qualification", T.StringType()),
                    T.StructField("reportercountry", T.StringType()),
                ]
            ),
        ),
        T.StructField("patient", PATIENT_TYPE),
    ]
)


def s3a(path: str) -> str:
    """Use Hadoop's S3 connector while still accepting an s3:// argument."""
    return "s3a://" + path[5:] if path.startswith("s3://") else path


def normalize_text(column: Column) -> Column:
    """Trim, uppercase, and collapse internal whitespace."""
    return F.upper(F.regexp_replace(F.trim(column), r"\s+", " "))


def parse_faers_date(column: Column) -> Column:
    """Parse common FAERS YYYYMMDD strings into a Spark date."""
    cleaned = F.regexp_replace(F.trim(column), r"[^0-9]", "")
    return F.to_date(cleaned, "yyyyMMdd")


def age_years(age: Column, unit: Column) -> Column:
    """Convert FAERS age-unit codes to years and null implausible values."""
    value = age.cast("double")
    code = F.trim(unit)
    converted = (
        F.when(code == "800", value * F.lit(10.0))  # decade
        .when(code == "801", value)  # year
        .when(code == "802", value / F.lit(12.0))  # month
        .when(code == "803", value / F.lit(52.1429))  # week
        .when(code == "804", value / F.lit(365.25))  # day
        .when(code == "805", value / F.lit(8766.0))  # hour
    )
    return F.when((converted >= 0) & (converted <= 120), converted)


def age_group(column: Column) -> Column:
    return (
        F.when(column.isNull(), "Unknown")
        .when(column < 18, "0-17")
        .when(column < 35, "18-34")
        .when(column < 50, "35-49")
        .when(column < 65, "50-64")
        .otherwise("65+")
    )


def sex_label(column: Column) -> Column:
    return (
        F.when(F.trim(column) == "1", "Male")
        .when(F.trim(column) == "2", "Female")
        .otherwise("Unknown")
    )


def yes_flag(column: Column) -> Column:
    return F.when(F.trim(column) == "1", F.lit(1)).otherwise(F.lit(0))

