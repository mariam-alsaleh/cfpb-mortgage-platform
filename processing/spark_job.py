"""Spark job: raw layer -> curated layer, aggregates, quarantine and quality report.

Inputs (from object storage):
  * latest historical full load  (state/latest_full_load.json -> complaints.csv)
  * every successful API run      (logs/api/run_id=*/run_log.json -> raw responses)

The job always rebuilds the complete curated snapshot from the raw layer, so
re-running it, or replaying the same API window, cannot inflate counts:
records are deduplicated by Complaint ID on every run.

The mortgage-filtered, canonicalised rows of a full load are cached in
curated/_staging/full_load/run_id=<id>/ so the multi-GB CSV is parsed once.

Usage:
  python -m processing.spark_job
  python -m processing.spark_job --skip-full-load      # API runs only (quick demo)
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import shutil
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.settings import Settings, get_settings, load_option_config, load_quality_thresholds
from ingestion.runlog import iso_now, new_run_id, run_log_key, setup_logging, utc_now
from ingestion.storage import BaseStore, get_store
from processing import quality, transform
from processing.schema import (API_FIELDS, API_RESPONSE_SCHEMA, CANONICAL_RAW, CSV_COLUMNS, csv_schema,
                               validate_csv_header)

log = logging.getLogger("spark_job")
csv.field_size_limit(sys.maxsize)
CURATED_PREFIX = "curated/complaints/option={option}"
AGG_PREFIX = "curated/aggregates/agg_monthly/option={option}"
STAGING_PREFIX = "curated/_staging/full_load/run_id={run_id}"


def build_spark(settings: Settings, app_name: str = "cfpb-mortgage-curation") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master(settings.spark_master)
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def _with_lineage(df: DataFrame, data_source: str) -> DataFrame:
    run_id = F.regexp_extract("raw_path", r"run_id=([^/]+)", 1)
    ts = F.regexp_extract(run_id, r"-(\d{8}T\d{6})Z", 1)
    return (df.withColumn("data_source", F.lit(data_source))
              .withColumn("source_run_id", run_id)
              .withColumn("ingested_at", F.to_timestamp(ts, "yyyyMMdd'T'HHmmss")))


def read_full_load_csv(spark: SparkSession, csv_path: Path, raw_key: str) -> DataFrame:
    with open(csv_path, newline="", encoding="utf-8", errors="replace") as fh:
        header = next(csv.reader(fh))
    validate_csv_header(header)
    df = spark.read.csv(str(csv_path), header=True, schema=csv_schema(header), multiLine=True,
                        escape='"', quote='"', mode="PERMISSIVE")
    df = df.select(*[F.col(f"`{src}`").alias(dst) for dst, src in CSV_COLUMNS.items()
                     if dst != "consumer_complaint_narrative" and src in header])
    return _with_lineage(df.withColumn("raw_path", F.lit(raw_key)), "full_load")


def read_api_responses(spark: SparkSession, local_root: Path, paths: list[Path]) -> DataFrame:
    df = spark.read.json([str(p) for p in paths], schema=API_RESPONSE_SCHEMA, multiLine=True)
    df = df.withColumn("_file", F.input_file_name()) \
           .select("_file", F.explode_outer("hits.hits").alias("hit")) \
           .filter(F.col("hit").isNotNull())
    df = df.select(
        *[F.col(f"hit._source.{src}").alias(dst) for dst, src in API_FIELDS.items()],
        # local copy lives at <work>/api_raw/<object key>; recover the object key for lineage
        F.regexp_extract("_file", r"api_raw/(.*)$", 1).alias("raw_path"),
    )
    return _with_lineage(df, "api")


def stage_full_load(spark, store: BaseStore, settings: Settings, option_cfg: dict, work: Path) -> tuple[DataFrame | None, dict]:
    if not store.exists("state/latest_full_load.json"):
        log.info("No historical full load found; continuing with API data only")
        return None, {"input": 0, "filtered_out": 0}
    pointer = store.get_json("state/latest_full_load.json")
    staging = STAGING_PREFIX.format(run_id=pointer["run_id"])
    local_stage = work / "staging" / pointer["run_id"]
    if not store.exists(f"{staging}/_stats.json"):
        log.info("Staging full load %s (first run for this archive: parsing the full CSV)", pointer["run_id"])
        csv_local = store.download_to(pointer["csv_key"], work / "full_load" / "complaints.csv")
        raw = transform.standardise(read_full_load_csv(spark, csv_local, pointer["csv_key"]))
        f = option_cfg["filters"]
        in_scope, _ = transform.apply_scope(raw, f["products"], f.get("sub_products"), f.get("issues"))
        total = raw.count()
        in_scope.write.mode("overwrite").parquet(str(local_stage))
        kept = spark.read.parquet(str(local_stage)).count()
        stats = {"input": total, "filtered_out": total - kept, "in_scope": kept, "run_id": pointer["run_id"]}
        store.upload_dir(local_stage, staging)
        store.put_json(f"{staging}/_stats.json", stats)
        shutil.rmtree(csv_local.parent, ignore_errors=True)
    else:
        log.info("Re-using staged full load %s", pointer["run_id"])
        if local_stage.exists():
            shutil.rmtree(local_stage)
        for key in store.list_keys(staging + "/"):
            if key.endswith(".parquet"):
                store.download_to(key, local_stage / Path(key).name)
        stats = store.get_json(f"{staging}/_stats.json")
    return spark.read.parquet(str(local_stage)), {"input": stats["input"], "filtered_out": stats["filtered_out"]}


def successful_api_runs(store: BaseStore) -> list[dict]:
    runs = []
    for key in store.list_keys("logs/api/"):
        if key.endswith("run_log.json"):
            entry = store.get_json(key)
            if entry.get("status") == "success":
                runs.append(entry)
    return sorted(runs, key=lambda r: r["run_id"])


def stage_api(spark, store: BaseStore, option_cfg: dict, work: Path) -> tuple[DataFrame | None, dict, list[str]]:
    runs = successful_api_runs(store)
    keys = [k for r in runs for k in r.get("raw_paths", []) if not k.endswith(".split.json")]
    if not keys:
        log.info("No successful API runs found")
        return None, {"input": 0, "filtered_out": 0}, []
    root = work / "api_raw"
    if root.exists():
        shutil.rmtree(root)
    paths = [store.download_to(k, root / k) for k in keys]
    raw = transform.standardise(read_api_responses(spark, root, paths))
    f = option_cfg["filters"]
    in_scope, out_scope = transform.apply_scope(raw, f["products"], f.get("sub_products"), f.get("issues"))
    total = raw.count()
    filtered = out_scope.count()
    return in_scope, {"input": total, "filtered_out": filtered}, [r["run_id"] for r in runs]


def run(store: BaseStore | None = None, settings: Settings | None = None, skip_full_load: bool = False,
        run_date: date | None = None, spark: SparkSession | None = None) -> dict:
    settings = settings or get_settings()
    store = store or get_store(settings)
    option_cfg, thresholds = load_option_config(), load_quality_thresholds()
    option = option_cfg["option_number"]
    run_id = new_run_id("spark")
    run_date = run_date or utc_now().date()
    work = Path(settings.work_dir) / "spark" / run_id
    work.mkdir(parents=True, exist_ok=True)
    run_log = {"run_id": run_id, "kind": "spark", "started_at": iso_now(), "status": "running"}
    own_spark = spark is None
    spark = spark or build_spark(settings)
    try:
        frames, input_total, filtered_total = [], 0, 0
        if not skip_full_load:
            full, stats = stage_full_load(spark, store, settings, option_cfg, work)
            if full is not None:
                frames.append(full.select(*CANONICAL_RAW, "raw_path", "data_source", "source_run_id", "ingested_at"))
            input_total += stats["input"]
            filtered_total += stats["filtered_out"]
        api, api_stats, api_runs = stage_api(spark, store, option_cfg, work)
        if api is not None:
            frames.append(api.select(*CANONICAL_RAW, "raw_path", "data_source", "source_run_id", "ingested_at"))
        input_total += api_stats["input"]
        filtered_total += api_stats["filtered_out"]
        if not frames:
            raise RuntimeError("No raw input found: run ingestion.historical_load or ingestion.api_collector first")

        in_scope = frames[0]
        for extra in frames[1:]:
            in_scope = in_scope.unionByName(extra)
        in_scope = in_scope.persist()

        valid, rejected = transform.validate(in_scope, run_date)
        rejected = rejected.persist()
        deduped, dedup_stats = transform.deduplicate(valid)
        enriched = transform.enrich(deduped, option_cfg, run_id).persist()
        curated = transform.select_curated(enriched)
        n_curated, n_rejected = enriched.count(), rejected.count()

        recon = quality.reconcile(input_records=input_total, filtered_out=filtered_total, rejected=n_rejected,
                                  duplicates_removed=dedup_stats["duplicates_removed"], curated=n_curated)
        latest_ingestion = enriched.agg(F.max("ingested_at")).collect()[0][0]
        report = quality.build_report(
            run_id=run_id, run_date=run_date, option_cfg=option_cfg, thresholds=thresholds, curated=enriched,
            rejected=rejected, recon=recon, dedup_stats=dedup_stats,
            latest_ingestion=latest_ingestion.isoformat() if latest_ingestion else None)
        report["inputs"] = {"api_runs": api_runs, "full_load_included": not skip_full_load}

        # quarantine + quality report are always written, even if the gate fails
        q_local = work / "quarantine"
        rejected.drop("reject_reasons").coalesce(1).write.mode("overwrite").parquet(str(q_local))
        store.upload_dir(q_local, f"quarantine/run_id={run_id}")
        quality_key = f"quality/run_id={run_id}/quality_report.json"
        store.put_json(quality_key, report)

        if report["status"] == "failed":
            raise quality.QualityGateError(f"Quality gate failed: {report['failed_checks']}")

        cur_local, agg_local = work / "curated", work / "agg_monthly"
        curated.repartition("year", "month").write.mode("overwrite").partitionBy("year", "month").parquet(str(cur_local))
        transform.monthly_aggregates(curated).coalesce(1).write.mode("overwrite").parquet(str(agg_local))
        cur_prefix, agg_prefix = CURATED_PREFIX.format(option=option), AGG_PREFIX.format(option=option)
        store.delete_prefix(cur_prefix + "/")
        store.delete_prefix(agg_prefix + "/")
        store.upload_dir(cur_local, cur_prefix)
        store.upload_dir(agg_local, agg_prefix)
        pointer = {"run_id": run_id, "curated_prefix": cur_prefix, "agg_prefix": agg_prefix,
                   "quality_key": quality_key, "curated_count": n_curated, "published_at": iso_now()}
        store.put_json("state/latest_curated.json", pointer)
        run_log.update(status="success", quality_status=report["status"], reconciliation=recon,
                       quality_key=quality_key, curated_prefix=cur_prefix)
        log.info("Spark run %s complete: %s", run_id, json.dumps(recon))
        return {"run_id": run_id, "report": report, "pointer": pointer}
    except Exception as exc:
        run_log.update(status="failed", error=str(exc))
        log.exception("Spark run failed")
        raise
    finally:
        run_log["finished_at"] = iso_now()
        store.put_json(run_log_key("spark", run_id), run_log)
        if own_spark:
            spark.stop()
        shutil.rmtree(work, ignore_errors=True)


def main(argv: list[str] | None = None) -> None:
    setup_logging()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--skip-full-load", action="store_true", help="Process API runs only")
    args = parser.parse_args(argv)
    result = run(skip_full_load=args.skip_full_load)
    print(json.dumps({"run_id": result["run_id"], "quality": result["report"]["status"],
                      "reconciliation": result["report"]["reconciliation"]}, indent=2))


if __name__ == "__main__":
    main()
