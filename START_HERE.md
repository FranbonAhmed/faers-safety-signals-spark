# Start here

This repository is the public portfolio edition of an end-to-end FDA FAERS pharmacovigilance project completed with Apache Spark and AWS. It contains the implementation, compact result artifacts, editable report and presentation, and a self-contained project website.

## Recommended review path

1. Read [`README.md`](README.md) for the project question, architecture, methods, and verified results.
2. Open [`docs/index.html`](docs/index.html) or the published GitHub Pages site for a visual walkthrough.
3. Read [`report/FAERS_Final_Project_Report_Portfolio_Edition.pdf`](report/FAERS_Final_Project_Report_Portfolio_Edition.pdf) for the full narrative.
4. Review [`presentation/FAERS_Final_Presentation_Portfolio_Edition.pptx`](presentation/FAERS_Final_Presentation_Portfolio_Edition.pptx) for the editable presentation.
5. Inspect [`src/`](src/) and [`scripts/`](scripts/) for the data, statistical, forecasting, and validation workflow.

## Completed scope

- Audited 20,644,682 latest-version reports, 76,818,305 drug rows, and 61,923,534 reaction rows.
- Normalized drug names and constructed report-level drug and reaction marginals.
- Completed all 64 restartable pair-count buckets and global ROR/PRR signal screening.
- Audited a 411.6-million-row temporal feature table and evaluated forecasting baselines and a gradient-boosted model.
- Recovered 445,194 predictions and ranked 1,000 anomalies.
- Benchmarked the same aggregation on one local core and four Spark executor cores.
- Produced nine final analytical figures, a report, presentation, speaking guide, and website.

## Responsible interpretation

FAERS is a spontaneous-reporting system. Disproportionality signals and reporting trends identify patterns for follow-up; they do not estimate incidence and do not establish causality or comparative product safety.

## Reproduction note

The original S3 buckets and EC2 instances were temporary course resources. Public configuration files therefore use placeholders. To reproduce the workflow, supply your own AWS storage paths and Spark master address as described in [`README.md`](README.md) and [`project_paths.example.sh`](project_paths.example.sh).
