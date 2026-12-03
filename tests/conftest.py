"""Shared fixtures: local object store, settings, Spark session and mongomock database."""
from __future__ import annotations

import sys
from pathlib import Path

import mongomock
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
FIXTURES = ROOT / "tests" / "fixtures"


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    monkeypatch.setenv("LOCAL_STORAGE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setenv("WORK_DIR", str(tmp_path / "work"))
    monkeypatch.setenv("SPARK_MASTER", "local[2]")
    monkeypatch.setenv("SPARK_DRIVER_MEMORY", "1g")
    monkeypatch.setenv("API_BACKOFF_SECONDS", "0")
    monkeypatch.setenv("API_PAGE_SIZE", "10")
    monkeypatch.setenv("API_WINDOW_DAYS", "7")
    monkeypatch.setenv("API_OVERLAP_DAYS", "3")
    monkeypatch.setenv("API_INITIAL_START", "2026-11-01")
    return tmp_path


@pytest.fixture
def settings(env):
    from config.settings import get_settings
    return get_settings()


@pytest.fixture
def store(env):
    from ingestion.storage import LocalStore
    return LocalStore(env / "lake")


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.master("local[2]").appName("tests")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def mongo_db():
    return mongomock.MongoClient(tz_aware=True)["cfpb_test"]
