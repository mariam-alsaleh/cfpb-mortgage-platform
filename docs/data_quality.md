# Data quality

Thresholds are fixed in `config/quality_thresholds.json` before interpreting results.

| Dimension | Check | Severity | Evidence in `quality_report.json` |
|---|---|---|---|
| Uniqueness | curated Complaint IDs present and unique | **fail** | `uniqueness` (records before/after, IDs with duplicates, conflicting versions) |
| Completeness | missing per field; sub-issue *not applicable* vs *missing* | warn (ZIP ≤ 10%, state ≤ 5%) | `completeness` |
| Validity | dates, state codes, Yes/No, intervals | fail (date_received) / warn (others) | `validity` with counts and examples |
| Consistency | product/issue/sub-issue labels across years, unmapped labels | report | `consistency` |
| Freshness | latest `date_received` vs run date; latest ingestion | warn (> 45 days) | `freshness` |
| Reconciliation | input = filtered + rejected + duplicates + curated | **fail** | `reconciliation` |

## Rejected vs flagged

* **Rejected** (moved to `quarantine/run_id=<id>/` with `reject_reason`): missing or non-numeric
  Complaint ID, missing/invalid/future `date_received`. These records can't be counted or trended.
* **Flagged** (kept, with a status field): invalid state, invalid timely flag, negative or missing interval.
  They are counted in totals but excluded from the measures they would distort.

## Gate behaviour

If any *fail* check fails, the Spark run writes the quality report and quarantine but **does not publish**
curated output. MongoDB and the dashboard keep serving the previous good snapshot.

## Known bad test records

The synthetic sample injects: an invalid date (`2023-02-30`), a missing ID, a duplicate ID with a
changed response, a negative interval, state `ZZ`, timely `Maybe`, and an old `MM/DD/YYYY` date.
`tests/test_quality.py` and `tests/test_end_to_end.py` show that each one is detected.
