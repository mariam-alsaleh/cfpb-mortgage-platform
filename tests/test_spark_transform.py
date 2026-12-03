"""Spark transformation tests: invalid dates, missing values, domain filters, historical labels, duplicate IDs."""
from __future__ import annotations

from datetime import date, datetime

import pytest

from config.settings import load_option_config
from processing import transform
from processing.schema import CANONICAL_RAW, validate_csv_header

OPTION = load_option_config()


def raw_row(**overrides):
    base = {c: None for c in CANONICAL_RAW}
    base.update({
        "complaint_id_raw": "100", "date_received_raw": "2024-03-05", "date_sent_to_company_raw": "2024-03-07",
        "product": "Mortgage", "sub_product": "Conventional home mortgage", "issue": "Struggling to pay mortgage",
        "sub_issue": "Foreclosure", "company": "Northfield Home Loans", "state": "CA", "zip_code": "900XX",
        "submitted_via": "Web", "company_response": "Closed with explanation", "timely_raw": "Yes",
        "raw_path": "raw/cfpb/full_load/x.csv", "data_source": "full_load", "source_run_id": "full-1",
        "ingested_at": datetime(2026, 11, 1),
    })
    base.update(overrides)
    return base


def df_of(spark, rows):
    cols = CANONICAL_RAW + ["raw_path", "data_source", "source_run_id", "ingested_at"]
    return spark.createDataFrame([tuple(r[c] for c in cols) for r in rows],
                                 schema=", ".join(f"{c} {'timestamp' if c == 'ingested_at' else 'string'}" for c in cols))


def pipeline(spark, rows, run_date=date(2026, 12, 1)):
    df = transform.standardise(df_of(spark, rows))
    scoped, out = transform.apply_scope(df, OPTION["filters"]["products"])
    valid, rejected = transform.validate(scoped, run_date)
    deduped, stats = transform.deduplicate(valid)
    return transform.enrich(deduped, OPTION, "spark-test"), rejected, out, stats


def test_invalid_and_future_dates_are_rejected_with_reasons(spark):
    rows = [raw_row(complaint_id_raw="1", date_received_raw="2023-02-30"),
            raw_row(complaint_id_raw="2", date_received_raw="2099-01-01"),
            raw_row(complaint_id_raw="3", date_received_raw=None),
            raw_row(complaint_id_raw="4")]
    curated, rejected, _, _ = pipeline(spark, rows)
    reasons = {r["complaint_id_raw"]: r["reject_reason"] for r in rejected.collect()}
    assert reasons == {"1": "invalid_date_received", "2": "future_date_received", "3": "missing_date_received"}
    assert [r["complaint_id"] for r in curated.collect()] == [4]


def test_alternative_date_formats_are_parsed(spark):
    rows = [raw_row(complaint_id_raw="1", date_received_raw="08/15/2016", date_sent_to_company_raw="08/16/2016"),
            raw_row(complaint_id_raw="2", date_received_raw="2025-10-02T17:45:30.000Z",
                    date_sent_to_company_raw="2025-10-03T09:00:00.000Z")]
    curated, rejected, _, _ = pipeline(spark, rows)
    got = {r["complaint_id"]: (r["date_received"], r["receipt_to_referral_days"]) for r in curated.collect()}
    assert got == {1: (date(2016, 8, 15), 1), 2: (date(2025, 10, 2), 1)}
    assert rejected.count() == 0


def test_missing_tokens_and_whitespace_are_normalised(spark):
    rows = [raw_row(complaint_id_raw=" 7 ", state=" ca ", zip_code="N/A", sub_issue="  ", company="  Big   Bank ",
                    timely_raw="yes")]
    curated, rejected, _, _ = pipeline(spark, rows)
    r = curated.collect()[0]
    assert r["complaint_id"] == 7 and r["state"] == "CA" and r["zip_code"] is None
    assert r["company"] == "Big Bank" and r["timely"] == "Yes" and r["sub_issue"] is None


def test_domain_filter_keeps_only_mortgage(spark):
    rows = [raw_row(complaint_id_raw="1"),
            raw_row(complaint_id_raw="2", product="Debt collection", sub_product="Mortgage debt"),
            raw_row(complaint_id_raw="3", product="Credit card"),
            raw_row(complaint_id_raw="4", product=None)]
    curated, _, out, _ = pipeline(spark, rows)
    assert [r["complaint_id"] for r in curated.collect()] == [1]
    assert out.count() == 3


def test_historical_labels_preserved_and_grouped(spark):
    rows = [raw_row(complaint_id_raw="1", date_received_raw="2015-06-01", date_sent_to_company_raw="2015-06-02",
                    issue="Loan modification,collection,foreclosure", sub_issue=None,
                    sub_product="Conventional fixed mortgage"),
            raw_row(complaint_id_raw="2", issue="Struggling to pay mortgage"),
            raw_row(complaint_id_raw="3", issue="Brand new CFPB label", sub_product="Brand new product")]
    curated, _, _, _ = pipeline(spark, rows)
    got = {r["complaint_id"]: r for r in curated.collect()}
    assert got[1]["issue"] == "Loan modification,collection,foreclosure"  # original preserved
    assert got[1]["issue_group"] == got[2]["issue_group"] == "Struggling to pay / loss mitigation"
    assert got[1]["sub_product_group"] == "Conventional"
    assert got[3]["issue_group"] == "Brand new CFPB label"  # unmapped keeps original
    assert got[1]["sub_issue_status"] == "not_applicable"


def test_duplicate_ids_keep_most_recent_version(spark):
    rows = [raw_row(complaint_id_raw="9", company_response="In progress", ingested_at=datetime(2026, 1, 1)),
            raw_row(complaint_id_raw="9", company_response="Closed with explanation", data_source="api",
                    raw_path="raw/cfpb/api/r.json", ingested_at=datetime(2026, 6, 1)),
            raw_row(complaint_id_raw="9", company_response="Closed with explanation", data_source="api",
                    raw_path="raw/cfpb/api/r2.json", ingested_at=datetime(2026, 6, 1))]
    curated, _, _, stats = pipeline(spark, rows)
    rows_out = curated.collect()
    assert len(rows_out) == 1
    assert rows_out[0]["company_response"] == "Closed with explanation"
    assert rows_out[0]["raw_path"] == "raw/cfpb/api/r2.json"
    assert stats == {"records_before": 3, "distinct_ids": 1, "ids_with_duplicates": 1,
                     "ids_with_conflicting_values": 1, "duplicates_removed": 2}


def test_negative_and_missing_intervals_are_flagged(spark):
    rows = [raw_row(complaint_id_raw="1", date_sent_to_company_raw="2024-03-01"),
            raw_row(complaint_id_raw="2", date_sent_to_company_raw=None),
            raw_row(complaint_id_raw="3", date_sent_to_company_raw="not a date"),
            raw_row(complaint_id_raw="4")]
    curated, _, _, _ = pipeline(spark, rows)
    got = {r["complaint_id"]: (r["interval_status"], r["receipt_to_referral_days"]) for r in curated.collect()}
    assert got == {1: ("negative", -4), 2: ("missing", None), 3: ("invalid_date", None), 4: ("valid", 2)}


def test_invalid_state_and_timely_are_flagged_not_rejected(spark):
    rows = [raw_row(complaint_id_raw="1", state="ZZ", timely_raw="Maybe")]
    curated, rejected, _, _ = pipeline(spark, rows)
    r = curated.collect()[0]
    assert r["state_status"] == "invalid" and r["timely_status"] == "invalid" and r["timely"] is None
    assert rejected.count() == 0


def test_csv_header_change_is_detected():
    with pytest.raises(ValueError, match="Complaint ID"):
        validate_csv_header(["Date received", "Product"])


def test_monthly_aggregates_count_distinct_ids(spark):
    rows = [raw_row(complaint_id_raw=str(i), timely_raw="Yes" if i % 2 else "No") for i in range(1, 7)]
    curated, _, _, _ = pipeline(spark, rows)
    agg = transform.monthly_aggregates(transform.select_curated(curated)).collect()
    assert sum(r["complaints"] for r in agg) == 6
    assert sum(r["timely_yes"] for r in agg) == 3 and sum(r["timely_no"] for r in agg) == 3
