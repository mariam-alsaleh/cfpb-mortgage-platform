"""MongoDB connection helpers."""
from __future__ import annotations

from pymongo import MongoClient
from pymongo.database import Database

from config.settings import Settings, get_settings

COMPLAINTS = "complaints"
AGG_MONTHLY = "agg_monthly"
PIPELINE_RUNS = "pipeline_runs"
QUALITY_REPORTS = "quality_reports"
SERVING_METADATA = "serving_metadata"


def get_client(settings: Settings | None = None) -> MongoClient:
    settings = settings or get_settings()
    return MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=settings.mongo_timeout_ms, tz_aware=True)


def get_db(settings: Settings | None = None, client: MongoClient | None = None) -> Database:
    settings = settings or get_settings()
    client = client or get_client(settings)
    return client[settings.mongo_db]
