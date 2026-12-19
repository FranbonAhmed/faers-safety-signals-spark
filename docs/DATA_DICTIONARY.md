# Corrected analytical data dictionary

## Unit of analysis

- `reports`: one latest version per `report_id`.
- `report_version_summary`: one row per `report_id`, summarizing all source versions.
- `drugs`: one deduplicated report–drug-role–indication row.
- `reactions`: one deduplicated report–MedDRA reaction term row.
- `suspect_drug_reaction_pairs`: one deduplicated report–suspect-drug–reaction row.

The same report can contribute several rows to the drug, reaction, and pair tables. Always use distinct `report_id` when the question asks for reports.

## Important fields

| Field | Meaning and use |
|---|---|
| `report_id` | Trimmed FAERS `safetyreportid`; key across tables. |
| `report_version` / `version_number` | Original version string and parsed numeric version selected as latest. |
| `receive_date` | Parsed top-level `receivedate`. |
| `receipt_date` | Parsed top-level `receiptdate`. |
| `event_date` | Receipt date, falling back to receive date; used for analytical partitions. It is a reporting date, not the date a reaction started. |
| `receipt_year`, `receipt_quarter`, `receipt_month` | Calendar features derived from `event_date`. |
| `serious_label` | 1 when serious code is 1, 0 when code is 2, otherwise null. |
| `patient_sex` | Male, Female, or Unknown from FAERS sex codes. |
| `age_years` | Onset age converted from FAERS unit codes; values outside 0–120 become null. |
| `age_group` | 0–17, 18–34, 35–49, 50–64, 65+, or Unknown. |
| outcome flags | Recorded death, hospitalization, life-threatening, disability, congenital anomaly, or other serious-outcome fields. They describe the report and do not prove drug causation. |
| `drug_name` | Normalized uppercase preferred name: active substance, then openFDA generic name, then medicinal product. Keep raw fields for auditing. |
| `drug_role_code` | 1 primary suspect; 2 secondary suspect; other roles are retained but are not suspect in the default analysis. |
| `is_suspect` | 1 for role 1 or 2. |
| `is_primary_suspect` | 1 for role 1 only. |
| `drug_indication` | Normalized reported indication; it may be missing or inconsistent. |
| `reaction_term` | Normalized reported MedDRA preferred term. |

## Version selection

Rows are ranked within `report_id` by numeric version descending, receipt date descending, receive date descending, and source filename as a deterministic final tie-breaker. Only rank 1 enters the latest reports and child tables. The separate version summary preserves counts and timing needed to describe updates.

