# Data dictionary — curated complaint record

Source field names: CSV header / API key. Curated Parquet path:
`curated/complaints/option=3/year=YYYY/month=MM/`. MongoDB collection: `complaints`.

| Field | Type (Parquet / MongoDB) | Source (CSV / API) | Rule |
|---|---|---|---|
| complaint_id | long / int64 (`_id`) | Complaint ID / complaint_id | digits only, else rejected; unique |
| date_received | date / Date (UTC) | Date received / date_received | `YYYY-MM-DD`, ISO timestamp, `MM/DD/YYYY` or `MM/DD/YY`; invalid, missing or future → rejected |
| date_sent_to_company | date / Date | Date sent to company / date_sent_to_company | same formats; invalid → `interval_status = invalid_date` |
| year, month, year_month, quarter | int, int, string, string | derived | from `date_received` |
| product | string | Product / product | original label; scope = `Mortgage` |
| sub_product | string | Sub-product / sub_product | original label |
| sub_product_group | string | derived | `config/option.json` mapping; unmapped → original |
| issue | string | Issue / issue | original label |
| issue_group | string | derived | maps pre/post April 2017 labels; unmapped → original |
| sub_issue | string | Sub-issue / sub_issue | original label or null |
| sub_issue_status | string | derived | `present`, `not_applicable` (issue never has sub-issues), `missing` |
| company | string | Company / company | trimmed, whitespace collapsed |
| state | string | State / state | upper-case |
| state_status | string | derived | `valid` (50 states, DC, territories, military codes), `invalid`, `missing` |
| zip_code | string | ZIP code / zip_code | CFPB may publish masked values like `902XX` |
| submitted_via | string | Submitted via / submitted_via | channel |
| company_response | string | Company response to consumer / company_response | category |
| company_public_response | string | Company public response / company_public_response | optional |
| timely | string | Timely response? / timely | `Yes`/`No`, otherwise null |
| timely_status | string | derived | `valid`, `invalid`, `missing` |
| receipt_to_referral_days | int | derived | `date_sent_to_company − date_received` |
| interval_status | string | derived | `valid`, `negative`, `missing`, `invalid_date` |
| tags | string | Tags / tags | e.g. Older American, Servicemember |
| consumer_disputed | string | Consumer disputed? | historical field |
| option_number | int | config | 3 |
| record_hash | string | derived | SHA-256 of business fields (detects conflicting duplicates) |
| data_source | string | lineage | `full_load` or `api` |
| source_run_id | string | lineage | ingestion run that produced the raw object |
| raw_path | string | lineage | exact raw object key |
| ingested_at | timestamp | lineage | from the run ID timestamp (UTC) |
| curated_run_id | string | lineage | Spark run that produced the record |

Missing-value tokens normalised to null: empty, `N/A`, `NA`, `None`, `null`, `-`.
`Consumer complaint narrative` is **not** curated. Narrative text and NLP are outside the project scope.

## Aggregate `agg_monthly`

Keys: `year_month, year, sub_product, sub_product_group, issue, issue_group, state, submitted_via,
company_response`.
Measures: `complaints` (distinct IDs), `timely_yes`, `timely_no`, `timely_missing_or_invalid`,
`interval_days_sum`, `interval_valid_n`, `interval_negative_n`, `interval_missing_n`.
Timely % = `timely_yes / (timely_yes + timely_no)`. Mean interval = `interval_days_sum / interval_valid_n`.

## What the data cannot tell us

* The data cover published complaints only. They are not all customers, loans or problems.
  Counts are not rates.
* A company with more complaints may service more loans. Complaint counts do not rank companies by quality.
* The receipt-to-referral interval is not the company's resolution time.
* The timely flag does not measure consumer satisfaction.
* Category labels changed in April 2017. The `*_group` fields are our approximation across the change.
