"""End-to-end pipeline runner: collect -> process (Spark) -> serve (MongoDB).

Examples:
  # scheduled-style incremental run (what the scheduler calls)
  python -m ingestion.run_pipeline

  # bounded manual run for the live demo
  python -m ingestion.run_pipeline --start 2026-11-25 --end 2026-11-27

  # replay: process + load again without collecting (counts must not change)
  python -m ingestion.run_pipeline --steps process,load

  # development: load the synthetic sample as the "full load" first
  python -m ingestion.run_pipeline --full-load-file tests/fixtures/sample_complaints.csv --steps full,process,load
"""
from __future__ import annotations

import argparse
import json
import logging
from datetime import date

from ingestion import api_collector, historical_load
from ingestion.runlog import setup_logging
from ingestion.storage import get_store

log = logging.getLogger("run_pipeline")
ALL_STEPS = ["full", "collect", "process", "load"]


def run(steps: list[str], start: date | None = None, end: date | None = None,
        full_load_file: str | None = None, skip_full_load: bool = False) -> dict:
    store = get_store()
    summary: dict = {}
    if "full" in steps:
        from config.settings import get_settings
        manifest = historical_load.run(store, get_settings().csv_url, full_load_file)
        summary["full_load"] = {"run_id": manifest["run_id"], "records": manifest["record_count"]}
    if "collect" in steps:
        result = api_collector.Collector(store).run(start, end)
        summary["collect"] = {k: result.get(k) for k in ("run_id", "status", "date_window", "record_count",
                                                          "retry_count", "high_water_mark_after")}
        if result["status"] != "success":
            log.error("Collection failed; processing continues with previously collected raw data")
    if "process" in steps:
        from processing import spark_job
        result = spark_job.run(store=store, skip_full_load=skip_full_load)
        summary["process"] = {"run_id": result["run_id"], "quality": result["report"]["status"],
                              "reconciliation": result["report"]["reconciliation"]}
    if "load" in steps:
        from database import load_mongo
        result = load_mongo.run(store=store)
        summary["load"] = {"run_id": result["run_id"], "served_count": result["served_count"],
                           "complaints": result["complaints"], "agg_monthly_docs": result["agg_monthly_docs"]}
    return summary


def main(argv: list[str] | None = None) -> None:
    setup_logging()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--steps", default="collect,process,load",
                        help=f"comma-separated subset of {ALL_STEPS}")
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--full-load-file", help="local .zip/.csv to use for the 'full' step instead of downloading")
    parser.add_argument("--skip-full-load", action="store_true", help="Spark processes API runs only")
    args = parser.parse_args(argv)
    steps = [s.strip() for s in args.steps.split(",") if s.strip()]
    unknown = set(steps) - set(ALL_STEPS)
    if unknown:
        parser.error(f"unknown steps: {unknown}")
    print(json.dumps(run(steps, args.start, args.end, args.full_load_file, args.skip_full_load), indent=2, default=str))


if __name__ == "__main__":
    main()
