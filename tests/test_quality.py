"""Data quality tests: required fields, valid categories, uniqueness, reconciliation and freshness."""
from __future__ import annotations

from datetime import date

from config.settings import load_option_config, load_quality_thresholds
from processing import quality, transform
from tests.test_spark_transform import df_of, raw_row

OPTION, THRESHOLDS = load_option_config(), load_quality_thresholds()


def report_for(spark, rows, run_date=date(2024, 4, 1), curated_override=None):
    df = transform.standardise(df_of(spark, rows))
    scoped, out = transform.apply_scope(df, OPTION["filters"]["products"])
    valid, rejected = transform.validate(scoped, run_date)
    deduped, stats = transform.deduplicate(valid)
    enriched = curated_override if curated_override is not None else transform.enrich(deduped, OPTION, "spark-t")
    recon = quality.reconcile(input_records=df.count(), filtered_out=out.count(), rejected=rejected.count(),
                              duplicates_removed=stats["duplicates_removed"], curated=enriched.count())
    return quality.build_report(run_id="spark-t", run_date=run_date, option_cfg=OPTION, thresholds=THRESHOLDS,
                                curated=enriched, rejected=rejected, recon=recon, dedup_stats=stats,
                                latest_ingestion=None)


def check(report, name):
    return next(c for c in report["checks"] if c["check"] == name)


def test_clean_data_passes_and_reconciles(spark):
    rows = [raw_row(complaint_id_raw=str(i)) for i in range(1, 21)] + [raw_row(complaint_id_raw="99", product="Credit card")]
    r = report_for(spark, rows)
    assert r["status"] == "passed", r["warnings"]
    assert r["reconciliation"] == {**r["reconciliation"], "input": 21, "filtered_out_of_scope": 1, "curated": 20,
                                   "balanced": True, "difference": 0}


def test_known_bad_records_are_detected(spark):
    rows = [raw_row(complaint_id_raw=str(i)) for i in range(1, 11)] + [
        raw_row(complaint_id_raw="1", company_response="Changed"),       # duplicate ID
        raw_row(complaint_id_raw="50", date_received_raw="2023-02-30"),  # invalid date
        raw_row(complaint_id_raw="51", state="ZZ"),                      # invalid state
        raw_row(complaint_id_raw="52", date_sent_to_company_raw="2024-01-01"),  # negative interval
    ]
    r = report_for(spark, rows)
    assert r["uniqueness"]["duplicates_removed"] == 1
    assert r["uniqueness"]["curated_duplicate_ids"] == 0
    assert r["validity"]["rejected_by_reason"] == {"invalid_date_received": 1}
    assert r["validity"]["state_status"]["invalid"] == 1
    assert r["validity"]["interval_status"]["negative"] == 1
    assert {"state_invalid_max", "negative_interval_max", "rejected_rate_max"} <= set(r["warnings"])
    assert r["reconciliation"]["balanced"]


def test_duplicate_ids_in_curated_output_fail_the_gate(spark):
    rows = [raw_row(complaint_id_raw="1"), raw_row(complaint_id_raw="2")]
    df = transform.standardise(df_of(spark, rows))
    valid, _ = transform.validate(df, date(2024, 4, 1))
    deduped, _ = transform.deduplicate(valid)
    enriched = transform.enrich(deduped, OPTION, "x")
    broken = enriched.unionByName(enriched.limit(1))  # simulate a dedup bug
    r = report_for(spark, rows, curated_override=broken)
    assert check(r, "curated_complaint_id_unique")["passed"] is False
    assert r["status"] == "failed" and "curated_complaint_id_unique" in r["failed_checks"]


def test_unbalanced_reconciliation_fails():
    recon = quality.reconcile(input_records=10, filtered_out=1, rejected=1, duplicates_removed=1, curated=6)
    assert recon["balanced"] is False and recon["difference"] == 1


def test_completeness_distinguishes_not_applicable_sub_issue(spark):
    rows = [raw_row(complaint_id_raw="1", issue="Other", sub_issue=None),            # issue never has sub-issues
            raw_row(complaint_id_raw="2", issue="Struggling to pay mortgage", sub_issue=None),  # missing
            raw_row(complaint_id_raw="3", issue="Struggling to pay mortgage", sub_issue="Foreclosure")]
    r = report_for(spark, rows)
    assert r["completeness"]["sub_issue"]["not_applicable"] == 1
    assert r["completeness"]["sub_issue"]["missing_where_applicable"] == 1


def test_freshness_warning_when_data_is_stale(spark):
    rows = [raw_row(complaint_id_raw="1", date_received_raw="2024-01-01", date_sent_to_company_raw="2024-01-02")]
    r = report_for(spark, rows, run_date=date(2024, 6, 1))
    assert check(r, "freshness_max_days")["passed"] is False
    assert r["freshness"]["latest_date_received"] == "2024-01-01"
    assert r["freshness"]["days_behind_run_date"] == 152
