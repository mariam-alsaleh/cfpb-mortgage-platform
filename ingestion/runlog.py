"""Run identifiers and structured run logs (stored in object storage under logs/)."""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s - %(message)s"


def setup_logging(level: int = logging.INFO) -> None:
    logging.basicConfig(level=level, format=LOG_FORMAT)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_now() -> str:
    return utc_now().isoformat(timespec="seconds")


def new_run_id(kind: str) -> str:
    """e.g. api-20261201T101500Z-3f9a1c"""
    return f"{kind}-{utc_now().strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"


def run_log_key(kind: str, run_id: str) -> str:
    return f"logs/{kind}/run_id={run_id}/run_log.json"
