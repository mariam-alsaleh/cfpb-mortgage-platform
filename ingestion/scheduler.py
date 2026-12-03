"""Simple scheduler: runs the incremental pipeline every SCHEDULE_HOURS hours.

Runs as the `scheduler` service in Docker Compose. A failed run is logged and
retried at the next tick; the API high-water mark only advances on success, so
nothing is skipped. Set SCHEDULER_RUN_ON_START=true to run once immediately.
"""
from __future__ import annotations

import logging
import os
import time

from config.settings import get_settings
from ingestion import run_pipeline
from ingestion.runlog import iso_now, setup_logging

log = logging.getLogger("scheduler")


def main() -> None:
    setup_logging()
    hours = get_settings().schedule_hours
    run_now = os.getenv("SCHEDULER_RUN_ON_START", "false").lower() == "true"
    log.info("Scheduler started: every %.1f hours (run on start: %s)", hours, run_now)
    if not run_now:
        time.sleep(hours * 3600)
    while True:
        log.info("Scheduled run starting at %s", iso_now())
        try:
            summary = run_pipeline.run(["collect", "process", "load"])
            log.info("Scheduled run finished: %s", summary)
        except Exception:  # keep the scheduler alive; the failure is in the run logs
            log.exception("Scheduled run failed")
        time.sleep(hours * 3600)


if __name__ == "__main__":
    main()
