import csv
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


REPORT_PATH = (
    "s3a://YOUR_FAERS_INPUT_BUCKET/"
    "processed/faers_latest_v2/reports"
)

REACTION_TOTALS = (
    "s3a://YOUR_FAERS_OUTPUT_BUCKET/"
    "faers-portfolio/final_v1/signals/"
    "marginals/reaction_totals"
)

TABLE_DIR = "outputs/final_eda/tables"
FIGURE_DIR = "outputs/final_figures"

TOP_DRUGS_FILE = (
    "outputs/statistical_analysis/"
    "top_normalized_suspect_drugs.csv"
)

TOP_SIGNALS_FILE = (
    "outputs/statistical_analysis/"
    "top_ror_prr_signals_by_support.csv"
)

MODEL_METRICS_FILE = (
    "outputs/ml/forecast_metrics.csv"
)

ANOMALIES_FILE = (
    "outputs/ml/"
    "forecast_anomalies_top500_by_year.csv"
)

os.makedirs(TABLE_DIR, exist_ok=True)
os.makedirs(FIGURE_DIR, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("faers-final-eda-and-figures")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def write_csv(path, rows, fieldnames):
    with open(
        path,
        "w",
        newline="",
        encoding="utf-8",
    ) as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=fieldnames,
        )
        writer.writeheader()
        writer.writerows(rows)


def read_csv(path):
    with open(
        path,
        "r",
        encoding="utf-8",
        newline="",
    ) as handle:
        return list(csv.DictReader(handle))


def number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def compact(text, limit=48):
    text = str(text)

    if len(text) <= limit:
        return text

    return text[: limit - 3] + "..."


plt.style.use("ggplot")

print("Aggregating corrected report-level EDA.", flush=True)

reports = spark.read.parquet(REPORT_PATH)

receipt_string = F.regexp_replace(
    F.col("receiptdate").cast("string"),
    r"[^0-9]",
    "",
)

report_data = (
    reports
    .withColumn(
        "analysis_year",
        F.substring(receipt_string, 1, 4)
        .cast("int"),
    )
    .withColumn(
        "analysis_month",
        F.substring(receipt_string, 5, 2)
        .cast("int"),
    )
    .withColumn(
        "analysis_quarter",
        (
            (
                F.col("analysis_month") - F.lit(1)
            ) / F.lit(3)
        ).cast("int") + F.lit(1),
    )
    .withColumn(
        "serious_flag",
        F.when(
            F.col("serious").cast("int") == 1,
            1,
        ).otherwise(0),
    )
    .withColumn(
        "death_flag",
        F.when(
            F.col("seriousnessdeath").cast("int") == 1,
            1,
        ).otherwise(0),
    )
    .withColumn(
        "hospitalization_flag",
        F.when(
            F.col(
                "seriousnesshospitalization"
            ).cast("int") == 1,
            1,
        ).otherwise(0),
    )
    .withColumn(
        "life_threatening_flag",
        F.when(
            F.col(
                "seriousnesslifethreatening"
            ).cast("int") == 1,
            1,
        ).otherwise(0),
    )
    .withColumn(
        "disabling_flag",
        F.when(
            F.col(
                "seriousnessdisabling"
            ).cast("int") == 1,
            1,
        ).otherwise(0),
    )
    .filter(
        F.col("analysis_year").between(
            2004,
            2026,
        )
    )
    .filter(
        F.col("analysis_month").between(
            1,
            12,
        )
    )
)

quarter_rows = (
    report_data
    .groupBy(
        "analysis_year",
        "analysis_quarter",
    )
    .agg(
        F.count("*").alias("report_count"),
        F.sum("serious_flag").alias(
            "serious_reports"
        ),
        F.sum("death_flag").alias(
            "death_reports"
        ),
        F.sum("hospitalization_flag").alias(
            "hospitalization_reports"
        ),
        F.sum("life_threatening_flag").alias(
            "life_threatening_reports"
        ),
        F.sum("disabling_flag").alias(
            "disabling_reports"
        ),
    )
    .orderBy(
        "analysis_year",
        "analysis_quarter",
    )
    .collect()
)

quarter_data = []

for row in quarter_rows:
    values = row.asDict()
    reports_n = int(values["report_count"])

    quarter_data.append({
        "year": int(values["analysis_year"]),
        "quarter": int(
            values["analysis_quarter"]
        ),
        "report_count": reports_n,
        "serious_reports": int(
            values["serious_reports"] or 0
        ),
        "serious_rate": (
            float(values["serious_reports"] or 0)
            / reports_n
        ),
        "death_reports": int(
            values["death_reports"] or 0
        ),
        "hospitalization_reports": int(
            values["hospitalization_reports"] or 0
        ),
        "life_threatening_reports": int(
            values["life_threatening_reports"] or 0
        ),
        "disabling_reports": int(
            values["disabling_reports"] or 0
        ),
    })

quarter_fields = [
    "year",
    "quarter",
    "report_count",
    "serious_reports",
    "serious_rate",
    "death_reports",
    "hospitalization_reports",
    "life_threatening_reports",
    "disabling_reports",
]

write_csv(
    os.path.join(
        TABLE_DIR,
        "reports_by_year_quarter.csv",
    ),
    quarter_data,
    quarter_fields,
)

year_accumulator = {}

for row in quarter_data:
    year = row["year"]

    if year not in year_accumulator:
        year_accumulator[year] = {
            "year": year,
            "report_count": 0,
            "serious_reports": 0,
            "death_reports": 0,
            "hospitalization_reports": 0,
            "life_threatening_reports": 0,
            "disabling_reports": 0,
            "quarters_available": 0,
        }

    target = year_accumulator[year]

    target["report_count"] += row["report_count"]
    target["serious_reports"] += row[
        "serious_reports"
    ]
    target["death_reports"] += row[
        "death_reports"
    ]
    target["hospitalization_reports"] += row[
        "hospitalization_reports"
    ]
    target["life_threatening_reports"] += row[
        "life_threatening_reports"
    ]
    target["disabling_reports"] += row[
        "disabling_reports"
    ]
    target["quarters_available"] += 1

year_data = []

for year in sorted(year_accumulator):
    row = year_accumulator[year]

    row["serious_rate"] = (
        row["serious_reports"]
        / row["report_count"]
    )

    year_data.append(row)

year_fields = [
    "year",
    "report_count",
    "serious_reports",
    "serious_rate",
    "death_reports",
    "hospitalization_reports",
    "life_threatening_reports",
    "disabling_reports",
    "quarters_available",
]

write_csv(
    os.path.join(
        TABLE_DIR,
        "reports_by_year.csv",
    ),
    year_data,
    year_fields,
)

print("Collecting top reaction totals.", flush=True)

reaction_rows = (
    spark.read.parquet(REACTION_TOTALS)
    .orderBy(
        F.col("reaction_report_count").desc()
    )
    .limit(50)
    .collect()
)

top_reactions = [
    {
        "reaction_name": row["reaction_name"],
        "reaction_report_count": int(
            row["reaction_report_count"]
        ),
    }
    for row in reaction_rows
]

write_csv(
    os.path.join(
        TABLE_DIR,
        "top_reactions.csv",
    ),
    top_reactions,
    [
        "reaction_name",
        "reaction_report_count",
    ],
)

top_drugs = read_csv(TOP_DRUGS_FILE)
top_signals = read_csv(TOP_SIGNALS_FILE)
model_metrics = read_csv(MODEL_METRICS_FILE)
anomalies = read_csv(ANOMALIES_FILE)

# Figure 1: scale of the analytical data.
scale_labels = [
    "Unique reports",
    "Drug rows",
    "Reaction rows",
    "Forecast rows",
]

scale_values = [
    20_644_682,
    76_818_305,
    61_923_534,
    411_635_448,
]

fig, ax = plt.subplots(figsize=(10, 6))

bars = ax.bar(
    scale_labels,
    [value / 1_000_000 for value in scale_values],
    color=[
        "#2A6FBB",
        "#4C956C",
        "#F4A261",
        "#8E5EA2",
    ],
)

ax.set_ylabel("Rows, millions")
ax.set_title("FAERS analytical scale")

for bar, value in zip(bars, scale_values):
    ax.text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height(),
        f"{value / 1_000_000:.1f}M",
        ha="center",
        va="bottom",
        fontweight="bold",
    )

fig.tight_layout()
fig.savefig(
    os.path.join(
        FIGURE_DIR,
        "01_data_scale.png",
    ),
    dpi=200,
)
plt.close(fig)

# Figure 2: reports by year.
years = [row["year"] for row in year_data]
year_counts = [
    row["report_count"] for row in year_data
]

fig, ax = plt.subplots(figsize=(12, 6))

ax.plot(
    years,
    year_counts,
    marker="o",
    linewidth=2,
    color="#2A6FBB",
)

ax.set_title(
    "FAERS latest-version reports by receipt year"
)
ax.set_xlabel("Year")
ax.set_ylabel("Reports")
ax.ticklabel_format(
    style="plain",
    axis="y",
)

if 2026 in years:
    index = years.index(2026)

    ax.annotate(
        "2026 contains Q1–Q2 only",
        xy=(2026, year_counts[index]),
        xytext=(2021, max(year_counts) * 0.80),
        arrowprops={"arrowstyle": "->"},
    )

fig.tight_layout()
fig.savefig(
    os.path.join(
        FIGURE_DIR,
        "02_reports_by_year.png",
    ),
    dpi=200,
)
plt.close(fig)

# Figure 3: serious-report rate.
serious_rates = [
    row["serious_rate"] * 100
    for row in year_data
]

fig, ax = plt.subplots(figsize=(12, 6))

ax.plot(
    years,
    serious_rates,
    marker="o",
    linewidth=2,
    color="#C44536",
)

ax.set_title(
    "Percentage of reports classified as serious"
)
ax.set_xlabel("Year")
ax.set_ylabel("Serious reports (%)")

fig.tight_layout()
fig.savefig(
    os.path.join(
        FIGURE_DIR,
        "03_serious_report_rate.png",
    ),
    dpi=200,
)
plt.close(fig)

# Figure 4: normalization impact.
normalization_labels = [
    "Raw drug names",
    "Normalized names",
]

normalization_values = [
    142_369,
    95_488,
]

fig, ax = plt.subplots(figsize=(8, 6))

bars = ax.bar(
    normalization_labels,
    normalization_values,
    color=["#E76F51", "#2A9D8F"],
)

ax.set_title(
    "Drug-name normalization reduced text variation"
)
ax.set_ylabel("Approximate distinct names")

for bar, value in zip(
    bars,
    normalization_values,
):
    ax.text(
        bar.get_x() + bar.get_width() / 2,
        bar.get_height(),
        f"{value:,}",
        ha="center",
        va="bottom",
        fontweight="bold",
    )

fig.tight_layout()
fig.savefig(
    os.path.join(
        FIGURE_DIR,
        "04_drug_name_normalization.png",
    ),
    dpi=200,
)
plt.close(fig)

# Figure 5: most frequently reported suspect drugs.
drug_plot = top_drugs[:15][::-1]

fig, ax = plt.subplots(figsize=(11, 8))

ax.barh(
    [
        compact(row["drug_name"], 40)
        for row in drug_plot
    ],
    [
        number(row["drug_report_count"])
        for row in drug_plot
    ],
    color="#4C956C",
)

ax.set_title(
    "Most frequently reported normalized suspect drugs"
)
ax.set_xlabel("Distinct reports")

fig.tight_layout()
fig.savefig(
    os.path.join(
        FIGURE_DIR,
        "05_top_suspect_drugs.png",
    ),
    dpi=200,
    bbox_inches="tight",
)
plt.close(fig)

# Figure 6: most frequently reported reactions.
reaction_plot = top_reactions[:15][::-1]

fig, ax = plt.subplots(figsize=(11, 8))

ax.barh(
    [
        compact(row["reaction_name"], 40)
        for row in reaction_plot
    ],
    [
        row["reaction_report_count"]
        for row in reaction_plot
    ],
    color="#F4A261",
)

ax.set_title(
    "Most frequently reported MedDRA reactions"
)
ax.set_xlabel("Distinct reports")

fig.tight_layout()
fig.savefig(
    os.path.join(
        FIGURE_DIR,
        "06_top_reactions.png",
    ),
    dpi=200,
    bbox_inches="tight",
)
plt.close(fig)

# Figure 7: high-confidence signals by support.
signal_plot = top_signals[:12][::-1]

signal_labels = [
    compact(
        f"{row['drug_name']} — "
        f"{row['reaction_name']}",
        58,
    )
    for row in signal_plot
]

fig, ax = plt.subplots(figsize=(12, 8))

ax.barh(
    signal_labels,
    [
        number(row["pair_report_count"])
        for row in signal_plot
    ],
    color="#8E5EA2",
)

ax.set_title(
    "High-confidence ROR/PRR signals "
    "with the greatest report support"
)
ax.set_xlabel("Reports containing the drug–reaction pair")

fig.tight_layout()
fig.savefig(
    os.path.join(
        FIGURE_DIR,
        "07_top_signal_support.png",
    ),
    dpi=200,
    bbox_inches="tight",
)
plt.close(fig)

# Figure 8: model comparison.
model_order = [
    "GBT_LOG",
    "LAG1",
    "SEASONAL",
    "ROLLING4",
]

validation = {
    row["model"]: row
    for row in model_metrics
    if row["split"] == "validation_2024"
}

test = {
    row["model"]: row
    for row in model_metrics
    if row["split"] == "test_2025"
}

x = list(range(len(model_order)))
width = 0.36

fig, axes = plt.subplots(
    1,
    2,
    figsize=(14, 6),
)

axes[0].bar(
    [value - width / 2 for value in x],
    [
        number(validation[model]["mae"])
        for model in model_order
    ],
    width,
    label="2024 validation",
    color="#457B9D",
)

axes[0].bar(
    [value + width / 2 for value in x],
    [
        number(test[model]["mae"])
        for model in model_order
    ],
    width,
    label="2025 test",
    color="#E76F51",
)

axes[0].set_xticks(x)
axes[0].set_xticklabels(
    model_order,
    rotation=20,
)
axes[0].set_ylabel("MAE: lower is better")
axes[0].set_title("Forecast error")
axes[0].legend()

axes[1].bar(
    [value - width / 2 for value in x],
    [
        number(validation[model]["r2"])
        for model in model_order
    ],
    width,
    label="2024 validation",
    color="#457B9D",
)

axes[1].bar(
    [value + width / 2 for value in x],
    [
        number(test[model]["r2"])
        for model in model_order
    ],
    width,
    label="2025 test",
    color="#E76F51",
)

axes[1].set_xticks(x)
axes[1].set_xticklabels(
    model_order,
    rotation=20,
)
axes[1].set_ylabel("R²: higher is better")
axes[1].set_title("Explained variation")
axes[1].legend()

fig.suptitle(
    "Complex GBT versus temporal forecasting baselines"
)
fig.tight_layout()

fig.savefig(
    os.path.join(
        FIGURE_DIR,
        "08_forecast_model_comparison.png",
    ),
    dpi=200,
    bbox_inches="tight",
)
plt.close(fig)

# Figure 9: largest ranked anomalies.
anomalies.sort(
    key=lambda row: number(
        row.get("anomaly_score")
    ),
    reverse=True,
)

anomaly_plot = anomalies[:12][::-1]

fig, ax = plt.subplots(figsize=(12, 8))

ax.barh(
    [
        compact(
            f"{row['drug_name']} — "
            f"{row['reaction_name']} "
            f"({row['year']} Q{row['quarter']})",
            65,
        )
        for row in anomaly_plot
    ],
    [
        number(row["anomaly_score"])
        for row in anomaly_plot
    ],
    color="#D1495B",
)

ax.set_title(
    "Largest unexpected quarterly reporting increases"
)
ax.set_xlabel("Standardized positive forecast residual")

fig.tight_layout()
fig.savefig(
    os.path.join(
        FIGURE_DIR,
        "09_top_reporting_anomalies.png",
    ),
    dpi=200,
    bbox_inches="tight",
)
plt.close(fig)

manifest = [
    "01_data_scale.png",
    "02_reports_by_year.png",
    "03_serious_report_rate.png",
    "04_drug_name_normalization.png",
    "05_top_suspect_drugs.png",
    "06_top_reactions.png",
    "07_top_signal_support.png",
    "08_forecast_model_comparison.png",
    "09_top_reporting_anomalies.png",
]

manifest_path = os.path.join(
    FIGURE_DIR,
    "figure_manifest.txt",
)

with open(
    manifest_path,
    "w",
    encoding="utf-8",
) as handle:
    handle.write("\n".join(manifest) + "\n")

print(
    f"FINAL_EDA_YEARS={len(year_data)}",
    flush=True,
)
print(
    f"FINAL_EDA_QUARTERS={len(quarter_data)}",
    flush=True,
)
print(
    f"FINAL_FIGURES={len(manifest)}",
    flush=True,
)
print(
    f"FIGURE_MANIFEST={manifest_path}",
    flush=True,
)
print("FINAL_EDA_COMPLETED", flush=True)

spark.stop()
