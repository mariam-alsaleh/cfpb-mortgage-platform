"""Load the curated layer into the MongoDB serving layer.

* complaints      - one document per curated complaint, _id = complaint_id (unique).
                    Bulk ReplaceOne upserts, so repeated loads are idempotent.
                    Documents no longer in the curated snapshot are removed.
* agg_monthly     - Spark aggregates; loaded into a temporary collection and
                    swapped in with renameCollection, so readers never see a
                    half-refreshed aggregate.
* pipeline_runs   - run logs (full load, API, Spark, Mongo) for freshness.
* quality_reports - quality report of each Spark run.
* serving_metadata - single 'latest' document read by the dashboard.

Usage:  python -m database.load_mongo
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import shutil
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow.dataset as ds
from pymongo import ReplaceOne
from pymongo.database import Database

from config.settings import Settings, get_settings
from database.indexes import AGG_INDEXES, create_indexes
from database.mongo import (AGG_MONTHLY, COMPLAINTS, PIPELINE_RUNS, QUALITY_REPORTS, SERVING_METADATA,
                            get_db)
from ingestion.runlog import iso_now, new_run_id, run_log_key, setup_logging
from ingestion.storage import BaseStore, get_store

log = logging.getLogger("load_mongo")
BATCH = 2000


def to_bson_value(v):
    """Dates are stored as BSON Date (UTC midnight) so range queries and $dateTrunc work."""
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    if isinstance(v, date):
        return datetime(v.year, v.month, v.day, tzinfo=timezone.utc)
    if hasattr(v, "item"):  # numpy scalars
        return v.item()
    return v


def iter_docs(path: Path, partitioned: bool):
    dataset = ds.dataset(str(path), format="parquet", partitioning="hive" if partitioned else None)
    for batch in dataset.to_batches(batch_size=BATCH):
        for row in batch.to_pylist():
            yield {k: to_bson_value(v) for k, v in row.items()}


def load_complaints(db: Database, path: Path, run_id: str) -> dict:
    coll = db[COMPLAINTS]
    stats = {"read": 0, "upserted": 0, "modified": 0, "matched": 0}
    ops = []

    def flush():
        if ops:
            res = coll.bulk_write(ops, ordered=False)
            stats["upserted"] += res.upserted_count
            stats["modified"] += res.modified_count
            stats["matched"] += res.matched_count
            ops.clear()

    for doc in iter_docs(path, partitioned=True):
        doc["year"], doc["month"] = int(doc["year"]), int(doc["month"])
        doc["_id"] = doc["complaint_id"]
        ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        stats["read"] += 1
        if len(ops) >= BATCH:
            flush()
    flush()
    stats["removed_not_in_snapshot"] = coll.delete_many({"curated_run_id": {"$ne": run_id}}).deleted_count
    return stats


def load_aggregates(db: Database, path: Path) -> int:
    tmp = db[f"{AGG_MONTHLY}_tmp"]
    tmp.drop()
    batch, n = [], 0
    for doc in iter_docs(path, partitioned=False):
        batch.append(doc)
        if len(batch) >= BATCH:
            tmp.insert_many(batch); n += len(batch); batch = []
    if batch:
        tmp.insert_many(batch); n += len(batch)
    if n == 0:
        db[AGG_MONTHLY].delete_many({})
        return 0
    tmp.create_indexes(AGG_INDEXES)
    tmp.rename(AGG_MONTHLY, dropTarget=True)
    return n


def sync_metadata(db: Database, store: BaseStore, pointer: dict) -> dict:
    for key in store.list_keys("logs/"):
        if key.endswith("run_log.json"):
            entry = store.get_json(key)
            entry["_id"] = entry["run_id"]
            db[PIPELINE_RUNS].replace_one({"_id": entry["_id"]}, entry, upsert=True)
    report = store.get_json(pointer["quality_key"])
    report["_id"] = report["run_id"]
    db[QUALITY_REPORTS].replace_one({"_id": report["_id"]}, json.loads(json.dumps(report, default=str)), upsert=True)
    last_api = db[PIPELINE_RUNS].find_one({"kind": "api", "status": "success"}, sort=[("finished_at", -1)])
    last_full = db[PIPELINE_RUNS].find_one({"kind": "full_load", "status": "success"}, sort=[("finished_at", -1)])
    meta = {
        "_id": "latest",
        "curated_run_id": pointer["run_id"],
        "curated_count": pointer["curated_count"],
        "quality_status": report["status"],
        "quality_warnings": report["warnings"],
        "latest_date_received": report["freshness"]["latest_date_received"],
        "latest_api_ingestion": last_api["finished_at"] if last_api else None,
        "latest_api_high_water_mark": last_api.get("high_water_mark_after") if last_api else None,
        "latest_full_load": last_full["finished_at"] if last_full else None,
        "serving_refreshed_at": iso_now(),
        "option": report["option"],
    }
    db[SERVING_METADATA].replace_one({"_id": "latest"}, meta, upsert=True)
    return meta


def run(store: BaseStore | None = None, db: Database | None = None, settings: Settings | None = None) -> dict:
    settings = settings or get_settings()
    store = store or get_store(settings)
    db = db if db is not None else get_db(settings)
    run_id = new_run_id("mongo")
    run_log = {"run_id": run_id, "kind": "mongo_load", "started_at": iso_now(), "status": "running"}
    work = Path(settings.work_dir) / "mongo" / run_id
    try:
        if not store.exists("state/latest_curated.json"):
            raise RuntimeError("No curated output published yet: run processing.spark_job first")
        pointer = store.get_json("state/latest_curated.json")
        create_indexes(db)
        cur_local = work / "curated"
        agg_local = work / "agg"
        for key in store.list_keys(pointer["curated_prefix"] + "/"):
            if key.endswith(".parquet"):
                store.download_to(key, cur_local / key[len(pointer["curated_prefix"]) + 1:])
        for key in store.list_keys(pointer["agg_prefix"] + "/"):
            if key.endswith(".parquet"):
                store.download_to(key, agg_local / Path(key).name)
        complaint_stats = load_complaints(db, cur_local, pointer["run_id"])
        agg_count = load_aggregates(db, agg_local)
        served = db[COMPLAINTS].count_documents({})
        if served != pointer["curated_count"]:
            raise RuntimeError(f"Reconciliation failed: curated={pointer['curated_count']} served={served}")
        run_log.update(status="success", finished_at=iso_now(), curated_run_id=pointer["run_id"],
                       complaints=complaint_stats, served_count=served, agg_monthly_docs=agg_count)
        store.put_json(run_log_key("mongo_load", run_id), run_log)
        meta = sync_metadata(db, store, pointer)
        log.info("Mongo load complete: %s", complaint_stats)
        return {**run_log, "metadata": meta}
    except Exception as exc:
        run_log.update(status="failed", finished_at=iso_now(), error=str(exc))
        store.put_json(run_log_key("mongo_load", run_id), run_log)
        log.exception("Mongo load failed")
        raise
    finally:
        shutil.rmtree(work, ignore_errors=True)


def main(argv: list[str] | None = None) -> None:
    setup_logging()
    argparse.ArgumentParser(description=__doc__).parse_args(argv)
    result = run()
    print(json.dumps({k: result[k] for k in ("run_id", "status", "complaints", "served_count", "agg_monthly_docs")},
                     indent=2, default=str))


if __name__ == "__main__":
    main()
