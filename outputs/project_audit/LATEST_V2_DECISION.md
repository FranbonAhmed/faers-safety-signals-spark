# FAERS latest-v2 dataset decision

Source:
s3://YOUR_FAERS_INPUT_BUCKET/processed/faers_latest_v2/

## Validated tables

- Reports: 20,644,682 rows and 20,644,682 distinct report IDs
- Drugs: 76,818,305 rows
- Reactions: 61,923,534 rows
- Date range: 2004-01-01 through 2026-06-30
- Latest report version selected for every report ID

## Required analytical corrections

1. Recode missing seriousness component flags as 0.
2. Retain the serious field and component flags as integer 0/1 variables.
3. Preserve route as route_code and map recognized codes to labels.
4. Represent missing route as UNKNOWN.
5. Normalize active substance names.
6. When active substance is missing, use cleaned medicinalproduct as fallback.
7. Remove the 35 missing drug names from drug-level analyses.
8. Remove the 102 missing reaction terms from drug-reaction analyses.
9. Treat 2026 as a partial year through June 30.
10. Count each report only once for each normalized drug-reaction pair.

Decision:
Use faers_latest_v2 as the canonical source. Retire the older failed
faers_analytics_v1 canonical build.
