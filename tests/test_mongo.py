"""MongoDB tests: safe upserts, unique index behaviour, correct aggregates, representative queries."""
from __future__ import annotations

from datetime import date, datetime, timezone

import pytest
from pymongo import ReplaceOne
from pymongo.errors import DuplicateKeyError

from database import queries as q
from database.indexes import create_indexes
from database.load_mongo import to_bson_value
from database.mongo import AGG_MONTHLY, COMPLAINTS


def complaint(cid, ym="2024-03", state="CA", timely="Yes", company="A", issue="Struggling to pay mortgage",
              sub_product="FHA mortgage", response="Closed with explanation"):
    y, m = map(int, ym.split("-"))
    return {"_id": cid, "complaint_id": cid, "date_received": datetime(y, m, 5, tzinfo=timezone.utc), "year": y,
            "month": m, "year_month": ym, "state": state, "timely": timely, "company": company, "issue": issue,
            "sub_issue": "Foreclosure", "sub_product": sub_product, "company_response": response}


def agg(ym, state, complaints, yes, no, sub_product="FHA mortgage", response="Closed with explanation",
        issue="Struggling to pay mortgage"):
    return {"year_month": ym, "year": int(ym[:4]), "state": state, "complaints": complaints, "timely_yes": yes,
            "timely_no": no, "timely_missing_or_invalid": complaints - yes - no, "interval_days_sum": complaints * 2,
            "interval_valid_n": complaints, "interval_negative_n": 0, "interval_missing_n": 0,
            "sub_product": sub_product, "sub_product_group": "FHA", "issue": issue, "issue_group": "x",
            "submitted_via": "Web", "company_response": response}


def test_upsert_is_idempotent(mongo_db):
    create_indexes(mongo_db)
    docs = [complaint(i) for i in range(1, 6)]
    for _ in range(3):  # repeated loads
        mongo_db[COMPLAINTS].bulk_write([ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs])
    assert mongo_db[COMPLAINTS].count_documents({}) == 5


def test_unique_index_rejects_duplicate_business_key(mongo_db):
    create_indexes(mongo_db)
    mongo_db[COMPLAINTS].insert_one(complaint(1))
    dup = complaint(1)
    dup["_id"] = "different-id"
    with pytest.raises(DuplicateKeyError):
        mongo_db[COMPLAINTS].insert_one(dup)


def test_bson_dates_are_utc_datetimes():
    assert to_bson_value(date(2024, 3, 5)) == datetime(2024, 3, 5, tzinfo=timezone.utc)
    assert to_bson_value(float("nan")) is None


def test_trend_and_timely_percentage_from_aggregates(mongo_db):
    mongo_db[AGG_MONTHLY].insert_many([agg("2024-01", "CA", 10, 8, 1), agg("2024-01", "TX", 5, 5, 0),
                                       agg("2024-02", "CA", 4, 2, 2)])
    rows = q.run(mongo_db, q.monthly_trend_pipeline(q.Filters()))
    assert [(r["_id"], r["complaints"]) for r in rows] == [("2024-01", 15), ("2024-02", 4)]
    jan = rows[0]
    assert jan["timely_pct"] == pytest.approx(13 / 14 * 100)  # missing/invalid excluded from denominator
    assert jan["timely_missing_or_invalid"] == 1


def test_filters_on_aggregates(mongo_db):
    mongo_db[AGG_MONTHLY].insert_many([agg("2023-12", "CA", 3, 3, 0), agg("2024-01", "CA", 10, 8, 1),
                                       agg("2024-01", "TX", 5, 5, 0), agg("2024-01", None, 2, 2, 0)])
    rows = q.run(mongo_db, q.state_pipeline(q.Filters(start_month="2024-01", end_month="2024-01",
                                                      states=["CA", q.MISSING_LABEL])))
    assert {r["_id"]: r["complaints"] for r in rows} == {"CA": 10, None: 2}


def test_company_and_sub_issue_queries_on_complaints(mongo_db):
    mongo_db[COMPLAINTS].insert_many([complaint(1, company="A"), complaint(2, company="A", timely="No"),
                                      complaint(3, company="B", response="Closed with monetary relief"),
                                      complaint(4, ym="2022-01", company="C")])
    f = q.Filters(start_month="2024-01", end_month="2024-12")
    comp = q.run_on_complaints(mongo_db, q.company_pipeline(f))
    assert [(r["_id"], r["complaints"]) for r in comp] == [("A", 2), ("B", 1)]
    assert comp[0]["timely_pct"] == 50.0
    assert comp[1]["monetary_relief_pct"] == 100.0
    sub = q.run_on_complaints(mongo_db, q.sub_issue_pipeline(f))
    assert sub[0]["complaints"] == 3


def test_invalid_filters_raise():
    with pytest.raises(ValueError):
        q.agg_match(q.Filters(start_month="2025-05", end_month="2024-01"))
    with pytest.raises(ValueError):
        q.agg_match(q.Filters(start_month="2025-13"))
