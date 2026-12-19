#!/usr/bin/env python3
"""Create report figures locally after syncing small EDA CSV outputs from S3."""

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd


def read_spark_csv(root: Path, folder: str) -> pd.DataFrame:
    candidates = sorted((root / folder).glob("part-*.csv"))
    if not candidates:
        raise FileNotFoundError(
            f"No Spark part CSV found in {root / folder}. Run `aws s3 sync` first."
        )
    return pd.concat((pd.read_csv(path) for path in candidates), ignore_index=True)


def save_current(path: Path) -> None:
    plt.tight_layout()
    plt.savefig(path, dpi=180, bbox_inches="tight")
    plt.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="outputs/eda_download")
    parser.add_argument("--output", default="outputs/figures")
    args = parser.parse_args()

    source = Path(args.input)
    destination = Path(args.output)
    destination.mkdir(parents=True, exist_ok=True)

    periods = read_spark_csv(source, "01_reports_by_quarter")
    periods["period"] = (
        periods["receipt_year"].astype(int).astype(str)
        + " Q"
        + periods["receipt_quarter"].astype(int).astype(str)
    )
    plt.figure(figsize=(11, 5))
    plt.plot(periods["period"], periods["reports"], marker="o")
    plt.xticks(rotation=45, ha="right")
    plt.title(
        f"FAERS reports by quarter ({periods['receipt_year'].min():.0f}–"
        f"{periods['receipt_year'].max():.0f})"
    )
    plt.xlabel("Receipt period")
    plt.ylabel("Latest-version reports")
    save_current(destination / "01_reports_by_quarter.png")

    missing = read_spark_csv(source, "02_missingness_by_year")
    plt.figure(figsize=(9, 5))
    plt.plot(
        missing["receipt_year"], missing["age_missing_rate"] * 100, marker="o", label="Age missing"
    )
    plt.plot(
        missing["receipt_year"], missing["sex_unknown_rate"] * 100, marker="o", label="Sex unknown"
    )
    plt.ylabel("Share of reports (%)")
    plt.xlabel("Receipt year")
    plt.title("Missing or unknown demographic fields")
    plt.legend()
    save_current(destination / "02_demographic_missingness.png")

    top_drugs = read_spark_csv(source, "05_top_suspect_drugs").sort_values("reports")
    plt.figure(figsize=(10, 8))
    plt.barh(top_drugs["drug_name"], top_drugs["reports"])
    plt.xlabel("Distinct latest-version reports")
    plt.ylabel("Standardized drug name")
    plt.title("Most frequently reported suspect drugs")
    save_current(destination / "03_top_suspect_drugs.png")

    top_reactions = read_spark_csv(source, "07_top_reactions").sort_values("reports")
    plt.figure(figsize=(10, 8))
    plt.barh(top_reactions["reaction_term"], top_reactions["reports"])
    plt.xlabel("Distinct latest-version reports")
    plt.ylabel("MedDRA preferred term")
    plt.title("Most frequently reported reaction terms")
    save_current(destination / "04_top_reactions.png")

    outcomes = read_spark_csv(source, "08_outcomes_by_demographic")
    outcomes["group"] = outcomes["age_group"].astype(str) + " / " + outcomes[
        "patient_sex"
    ].astype(str)
    chart = outcomes.set_index("group")[["hospitalization_share", "death_share"]] * 100
    chart.plot(kind="bar", figsize=(12, 6))
    plt.ylabel("Share of reports (%)")
    plt.xlabel("Age group / reported sex")
    plt.title("Recorded outcomes by demographic group")
    plt.legend(["Hospitalization", "Death"])
    save_current(destination / "05_outcomes_by_demographic.png")

    print(f"Saved figures to {destination.resolve()}")


if __name__ == "__main__":
    main()

