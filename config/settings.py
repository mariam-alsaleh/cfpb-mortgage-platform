"""Central configuration, read from environment variables.

All secrets (MinIO keys, MongoDB credentials) come from the environment / a local
.env file that is never committed. See config/.env.example for placeholders.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

try:  # optional: load a local .env when running outside Docker
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = REPO_ROOT / "config"


def _env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name)
    return value if value not in (None, "") else default


def _env_int(name: str, default: int) -> int:
    return int(_env(name, str(default)))


def _env_float(name: str, default: float) -> float:
    return float(_env(name, str(default)))


@dataclass(frozen=True)
class Settings:
    # Project option
    option_number: int = field(default_factory=lambda: _env_int("OPTION_NUMBER", 3))
    option_name: str = field(default_factory=lambda: _env("OPTION_NAME", "Mortgages"))

    # Storage
    storage_backend: str = field(default_factory=lambda: _env("STORAGE_BACKEND", "s3"))  # s3 | local
    local_storage_root: str = field(default_factory=lambda: _env("LOCAL_STORAGE_ROOT", "/data/lake"))
    minio_endpoint: str = field(default_factory=lambda: _env("MINIO_ENDPOINT", "http://minio:9000"))
    minio_access_key: str | None = field(default_factory=lambda: _env("MINIO_ACCESS_KEY"))
    minio_secret_key: str | None = field(default_factory=lambda: _env("MINIO_SECRET_KEY"))
    bucket: str = field(default_factory=lambda: _env("MINIO_BUCKET", "cfpb-platform"))
    work_dir: str = field(default_factory=lambda: _env("WORK_DIR", "/data/work"))

    # Sources
    csv_url: str = field(
        default_factory=lambda: _env("CFPB_CSV_URL", "https://files.consumerfinance.gov/ccdb/complaints.csv.zip")
    )
    api_url: str = field(
        default_factory=lambda: _env(
            "CFPB_API_URL",
            "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/",
        )
    )

    # Collector behaviour
    api_page_size: int = field(default_factory=lambda: _env_int("API_PAGE_SIZE", 100))
    api_timeout_seconds: float = field(default_factory=lambda: _env_float("API_TIMEOUT_SECONDS", 30))
    api_max_retries: int = field(default_factory=lambda: _env_int("API_MAX_RETRIES", 4))
    api_backoff_seconds: float = field(default_factory=lambda: _env_float("API_BACKOFF_SECONDS", 2))
    api_window_days: int = field(default_factory=lambda: _env_int("API_WINDOW_DAYS", 7))
    api_overlap_days: int = field(default_factory=lambda: _env_int("API_OVERLAP_DAYS", 30))
    api_initial_start: str = field(default_factory=lambda: _env("API_INITIAL_START", "2025-01-01"))
    api_max_result_window: int = field(default_factory=lambda: _env_int("API_MAX_RESULT_WINDOW", 10000))
    schedule_hours: float = field(default_factory=lambda: _env_float("SCHEDULE_HOURS", 24))

    # Spark
    spark_master: str = field(default_factory=lambda: _env("SPARK_MASTER", "local[*]"))
    spark_driver_memory: str = field(default_factory=lambda: _env("SPARK_DRIVER_MEMORY", "3g"))

    # MongoDB
    mongo_uri: str = field(default_factory=lambda: _env("MONGO_URI", "mongodb://mongodb:27017"))
    mongo_db: str = field(default_factory=lambda: _env("MONGO_DB", "cfpb"))
    mongo_timeout_ms: int = field(default_factory=lambda: _env_int("MONGO_TIMEOUT_MS", 3000))


def get_settings() -> Settings:
    return Settings()


def load_option_config() -> dict:
    """Product filter and analytical mappings for the selected option."""
    with open(CONFIG_DIR / "option.json", encoding="utf-8") as fh:
        return json.load(fh)


def load_quality_thresholds() -> dict:
    with open(CONFIG_DIR / "quality_thresholds.json", encoding="utf-8") as fh:
        return json.load(fh)
