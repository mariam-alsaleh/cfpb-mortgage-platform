# Testing

Run: `make test` (inside Docker) or `pytest -q` (Python 3.11 + Java 17 locally). 46 tests.

| Area | Minimum examples required by the brief | Where |
|---|---|---|
| Collector | known date window, pagination, timeout/HTTP failure, empty response, repeated request | `test_collector.py` |
| Spark transformation | invalid dates, missing values, domain filters, historical labels, duplicate IDs | `test_spark_transform.py` |
| Data quality | required fields, valid categories, uniqueness, reconciliation, freshness | `test_quality.py` |
| MongoDB | safe upserts, unique index, correct aggregates, representative queries | `test_mongo.py` (+ `make benchmark` on a real server) |
| Dashboard | empty selection, invalid date range, missing category, DB unavailable, layout | `test_dashboard.py` |
| Storage | MinIO (S3) and local backends | `test_storage.py` |
| End to end | sample raw → Spark → MongoDB with counts reconciled; replay not inflated | `test_end_to_end.py` |

## Known bad record introduced during development

The synthetic sample contains an invalid date (`2023-02-30`) and a duplicate Complaint ID.
`test_known_bad_records_are_detected` and the end-to-end test show that the invalid date is
quarantined with reason `invalid_date_received`. They also show the duplicate is removed (counted in
`duplicates_removed`), and that a simulated dedup bug fails the quality gate
(`test_duplicate_ids_in_curated_output_fail_the_gate`).

## Defects found and corrected

| # | Defect | How it was found | Fix |
|---|---|---|---|
| 1 | API requests with `format=json` returned HTTP 404 | Manual check against the live API | Parameter removed; test asserts it is not sent |
| 2 | Duplicate versions with equal ingestion time, source and path were kept in arbitrary order | Review of the dedup rule | `record_hash` added as final deterministic tie-break |
| 3 | Company "share" was computed against the top 15 companies, overstating shares | Dashboard review | Share now uses the total of the whole selection |
| 4 | Streamlit's cached DB connection hid the "database unavailable" path in tests | `test_database_unavailable_shows_friendly_error` failed | Tests clear `st.cache_resource` |

| 5 | MinIO image pull failed (`401 UNAUTHORIZED`): official image no longer public | First `make up` on a Mac | Pinned `bitnamilegacy/minio:2025.7.23-debian-12-r5` |
| 6 | Each MinIO upload took ~30 s and logged a `MissingHeaderBodySeparatorDefect` traceback | Timestamps in the `make sample` log | Drop the `Expect: 100-continue` header; sample run went from ~2 min to ~10 s |
| 7 | Collector fetched 61,751 API records but only 9,951 were unique: the API ignores `frm` and returned page 1 for every page | Reconciliation of the first real run (`duplicates_removed` = 51,800) and the collector's count warnings | Paginate with `search_after`; count unique IDs; fail the run if a window is incomplete (regression tests added) |

Add further defects here as the team finds them (date, test, fix, commit/PR link).
