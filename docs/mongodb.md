# MongoDB serving layer

## Document model

`complaints` — one document per curated complaint (fields as in the data dictionary):

```json
{
  "_id": 16280215, "complaint_id": 16280215,
  "date_received": {"$date": "2025-10-01T00:00:00Z"}, "date_sent_to_company": {"$date": "2025-10-01T00:00:00Z"},
  "year": 2025, "month": 10, "year_month": "2025-10", "quarter": "2025-Q4",
  "product": "Mortgage", "sub_product": "Conventional home mortgage", "sub_product_group": "Conventional",
  "issue": "Struggling to pay mortgage", "issue_group": "Struggling to pay / loss mitigation",
  "sub_issue": "Foreclosure", "company": "…", "state": "CA", "state_status": "valid",
  "submitted_via": "Web", "company_response": "Closed with explanation", "timely": "Yes",
  "receipt_to_referral_days": 0, "interval_status": "valid",
  "data_source": "api", "source_run_id": "api-…", "raw_path": "raw/cfpb/api/…", "curated_run_id": "spark-…"
}
```

* **Date type:** BSON `Date` at UTC midnight. Range filters use the index, and the dashboard's month
  boundaries are exact (`$gte` first day, `$lt` first day of the next month).
* **Uniqueness:** `_id` = Complaint ID **and** a unique index `uniq_complaint_id`. A second document
  with the same business key fails with `DuplicateKeyError` (tested).
* **Loading:** bulk `ReplaceOne(upsert=True)` in batches of 2,000, unordered. Re-running the load
  leaves the document count unchanged. Documents from older curated runs that are no longer in the
  snapshot are deleted, and the loader then checks served count = curated count.
* **Aggregates:** `agg_monthly` is loaded into `agg_monthly_tmp`, indexed, then
  `renameCollection(dropTarget=True)`. It is refreshed on every load because it is rebuilt from the same
  curated snapshot.

## Indexes (`database/indexes.py`)

| Collection | Index | Supports |
|---|---|---|
| complaints | `{complaint_id: 1}` unique | business key, upserts |
| complaints | `{date_received: 1}` | date-range filter (always present) |
| complaints | `{sub_product: 1, date_received: 1}` | sub-product filter + date range |
| complaints | `{state: 1, date_received: 1}` | state filter + date range |
| complaints | `{issue: 1, date_received: 1}` | issue filter + sub-issue view |
| complaints | `{company: 1, date_received: 1}` | company view |
| agg_monthly | `{year_month: 1}`, `{sub_product: 1, year_month: 1}`, `{state: 1, year_month: 1}`, `{issue: 1, year_month: 1}` | dashboard filters |

Compound indexes put the equality field first and the range field last (equality → sort → range).

## Example aggregation queries (`database/queries.py`, run with `make queries`)

1. **Monthly trend with timely %**: `$match` period/filters on `agg_monthly` → `$group` by `year_month`
   summing counts → `$addFields` timely % = yes / (yes + no).
2. **Issue and sub-issue mix**: `$match` on `complaints` → `$group` by `{issue, sub_issue}` (null →
   "(no sub-issue)") → top 30.
3. **Complaints by state**: `$group` by `state` with share of selection.
4. **Company response categories with timely %**: `$group` by `company_response`.
5. **Sub-product group comparison**: `$group` by `sub_product_group`, with response mix within each group.
6. **Top companies**: `$group` by `company` on `complaints` with timely % and monetary-relief %.
7. **Receipt-to-referral interval by year**: `interval_days_sum / interval_valid_n`, plus negative and
   missing counts.

## Index benchmark

`make benchmark` drops the secondary indexes, runs five representative queries with
`explain("executionStats")` and the median of 7 wall-clock runs, recreates the indexes and repeats.
Results go to `docs/index_benchmark.md`. Run it on the full dataset. Expect COLLSCAN → IXSCAN and a large
drop in documents examined on `complaints`, and little difference on the small `agg_monthly` collection.
