"""End to end: a small sample moves raw -> Spark -> MongoDB with counts reconciled at each stage,
and replaying the same API window does not inflate curated or served counts."""
from __future__ import annotations

import csv
import json
from datetime import date

from database import load_mongo
from database import queries as q
from database.mongo import AGG_MONTHLY, COMPLAINTS
from ingestion import historical_load
from ingestion.api_collector import CfpbApiClient, Collector
from processing import spark_job
from tests.conftest import FIXTURES
from tests.fixtures.generate_fixtures import build_api_records
from tests.test_collector import FakeSession

RUN_DATE = date(2026, 11, 25)


def _csv_rows():
    with open(FIXTURES / "sample_complaints.csv", newline="") as fh:
        return list(csv.DictReader(fh))


def _collect(store, settings, records):
    collector = Collector(store, settings, CfpbApiClient(settings, session=FakeSession(records), sleep=lambda s: None))
    return collector.run(date(2026, 11, 1), date(2026, 11, 20))


def test_pipeline_reconciles_and_replay_is_not_inflated(store, settings, spark, mongo_db):
    # 1. raw: historical sample + one API run
    manifest = historical_load.run(store, settings.csv_url, str(FIXTURES / "sample_complaints.csv"))
    rows = _csv_rows()
    assert manifest["record_count"] == len(rows)
    raw_manifest = store.get_json(manifest["files"][0]["key"].rsplit("/", 1)[0] + "/manifest.json")
    assert raw_manifest["files"][1]["sha256"] and raw_manifest["source_url"].startswith("file://")

    api_records = build_api_records(n=25, end=date(2026, 11, 20))
    api_records[0]["Complaint ID"] = rows[0]["Complaint ID"]  # same complaint also in the full load
    log = _collect(store, settings, api_records)
    assert log["status"] == "success" and log["record_count"] == 25

    # 2. Spark
    first = spark_job.run(store=store, settings=settings, run_date=RUN_DATE, spark=spark)
    recon = first["report"]["reconciliation"]
    assert recon["balanced"]
    assert recon["input"] == len(rows) + 25
    in_scope_csv = sum(1 for r in rows if r["Product"] == "Mortgage")
    assert recon["in_scope"] == in_scope_csv + 25
    assert recon["rejected"] == 2                 # invalid date + missing ID (injected)
    assert recon["duplicates_removed"] == 2       # injected CSV duplicate + API/full-load overlap
    curated = recon["curated"]

    # 3. MongoDB
    loaded = load_mongo.run(store=store, db=mongo_db, settings=settings)
    assert loaded["served_count"] == curated == mongo_db[COMPLAINTS].count_documents({})
    agg_total = sum(d["complaints"] for d in mongo_db[AGG_MONTHLY].find())
    assert agg_total == curated
    trend_total = sum(r["complaints"] for r in q.run(mongo_db, q.monthly_trend_pipeline(q.Filters())))
    assert trend_total == curated

    # the API version (newer) of the overlapping complaint wins
    doc = mongo_db[COMPLAINTS].find_one({"_id": int(rows[0]["Complaint ID"])})
    assert doc["data_source"] == "api"

    # 4. replay the same source window: new raw run, same data
    replay = _collect(store, settings, api_records)
    assert replay["status"] == "success"
    second = spark_job.run(store=store, settings=settings, run_date=RUN_DATE, spark=spark)
    assert second["report"]["reconciliation"]["curated"] == curated
    assert second["report"]["reconciliation"]["duplicates_removed"] == 2 + 25
    load_mongo.run(store=store, db=mongo_db, settings=settings)
    assert mongo_db[COMPLAINTS].count_documents({}) == curated
    assert sum(r["complaints"] for r in q.run(mongo_db, q.monthly_trend_pipeline(q.Filters()))) == curated

    # quality report and lineage are stored
    report = store.get_json(second["pointer"]["quality_key"])
    assert report["uniqueness"]["curated_duplicate_ids"] == 0
    assert json.dumps(report)  # serialisable
    assert doc["raw_path"].startswith("raw/cfpb/api/")
