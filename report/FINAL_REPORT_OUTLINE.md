# Final report outline

## Main report, approximately 10 pages

### 1. Executive summary

State the safety-reporting problem, verified dataset scale, strongest two or three findings, model performance relative to baselines, and how the results could prioritize review. Avoid causal language.

### 2. Problem and questions

Explain why large-scale post-market reports are useful and list the final 10 questions by EDA and statistical/ML section.

### 3. Data

Give the openFDA source link, download date, verified period, partial-period status, source file/byte/row counts, important fields, one-to-many structure, latest-version rule, and missingness.

### 4. Distributed methods

Describe the EC2 Spark cluster, S3 paths, Parquet partitioning, JSON parsing, version ranking, normalization, joins, aggregations, shuffle-heavy pair table, and validation checks. Include a small architecture diagram and measured runtimes.

### 5. EDA findings

Use a small number of readable figures. Each subsection should state the question, method, result, interpretation, and limitation. Include denominators and Unknown categories.

### 6. Statistical signal detection

Define the 2×2 report table, ROR, PRR, minimum pair count, and 95% ROR confidence interval. Show selected high-volume signals and explain that disproportionality is a screening association.

### 7. Machine learning

Describe features, temporal split, leakage controls, class balance, baseline, metrics, model result, and error analysis. For clustering, explain normalization, K comparison, silhouette score, and representative drug/reaction profiles. Include forecasting only if the history threshold is met.

### 8. Recommendations

Recommend review priorities, data-quality monitoring, sensitivity checks, and how future work could add exposure denominators or linked clinical data.

### 9. Limitations and ethics

Cover underreporting, stimulated reporting, duplicates/updates, missing demographics, name normalization, multiple drugs/reactions per report, lack of exposure denominators, and the danger of treating a report as verified causation.

### 10. Conclusion

Answer the high-level problem with the evidence actually produced.

## Technical appendix

Include the data dictionary, S3 layout, full transformation rules, validation JSON, exact Spark commands, cluster configuration, Spark UI evidence, runtimes, model parameters, full metric tables, sensitivity analyses, repository links, and contribution table based on Git history.

