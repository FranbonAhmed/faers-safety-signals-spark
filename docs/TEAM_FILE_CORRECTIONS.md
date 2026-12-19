# Corrections needed in the team's current files

## Keep these parts

- The openFDA ZIP download and original Parquet conversion establish data provenance.
- The schema inspection, 2023–2025 row counts, and demographic missingness are useful Milestone 2 evidence.
- Filtering drug role code `1` for a primary-suspect sensitivity analysis is reasonable.
- The report correctly warns that FAERS counts do not establish causality or event incidence.

## Do not use the old files as the final pipeline

| Existing file or report section | Problem | Correction in this package |
|---|---|---|
| `legacy_src/Sample_EDA/06_drug_analysis.py` | Reads 2023 only but names its CSV and title 2004–2026; the PNG name says 2024–2026. | `03_run_eda.py` discovers the period from validated data, and `08_make_figures.py` derives the title from the output years. |
| Milestone 2 suspect-drug table and chart | The table reports a much larger leading count than the chart, suggesting different periods or filters. | Regenerate both from `05_top_suspect_drugs` in the same EDA run. |
| `legacy_src/Convert_Data/flatten_faers.py` | Defaults omit 2023–2025, forces `local[*]`, processes one file at a time, and uses `toLocalIterator()` plus driver-side PyArrow writes. | `01_build_canonical_tables.py` reads and writes distributed Spark DataFrames across the selected cluster. |
| `legacy_src/data_quality/01_duplicate_reports.py` | Forces `local[2]` and removes only byte-identical rows. It does not choose the latest FAERS report version. | The canonical builder ranks numeric versions per report ID and keeps one latest row. |
| `legacy_src/data_quality/validate_cleaned_data.py` | Uses hard-coded expected counts that are not evidence of the current S3 snapshot. | `02_validate_canonical.py` measures current tables and checks keys and orphans. |
| Multiple old quality scripts | Output folders alternate between `2023` and `year_2023`, and summary scripts expect files that other scripts do not always produce. | One validation JSON has a pass/fail status and measured counts. |
| Old EDA scripts | Mix all years, 2023-only results, and hard-coded date labels. | Every final output comes from `faers_analytics_v1` and has measured coverage. |
| Current report | Says “Working draft,” contains future-tense unfinished tasks, and does not give a final cross-year version check. | Replace future tense after rerunning; add snapshot, version rule, validation result, and consistent chart captions. |
| Repository archive | Contains `__pycache__` and compiled `.pyc` files but no root run order or dependency file. | `.gitignore`, `requirements.txt`, this README, and numbered scripts define the run order. |

## Specific report edits

1. Replace “351 files and 4,139,786 reports” with “351 source Parquet files and 4,139,786 source rows” until latest-version processing proves the report count.
2. State whether “suspect” means role 1 only or roles 1 and 2. The corrected default is roles 1 and 2, with role 1 as a sensitivity analysis.
3. For every table, count distinct latest-version `report_id`, not raw array rows.
4. Label reaction terms as reported MedDRA preferred terms. Do not call every term a confirmed clinical symptom.
5. Show Unknown as a demographic category and report missingness beside demographic comparisons.
6. Add the exact maximum 2026 receipt date if partial 2026 data is used.
7. Replace the current suspected-drug table and graph together; do not keep either old item.
8. Remove “we will finish” language once results are present.

## Scope decision

Do not silently combine MAUDE device reports with FAERS drug reports. They have different reporting systems, fields, denominators, and safety questions. Add MAUDE only if the professor approves a revised scope and the group designs a separate device analysis before making a careful comparison.

