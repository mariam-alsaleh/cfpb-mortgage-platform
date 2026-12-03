"""Dashboard tests: empty selections, invalid date range, missing category, DB unavailable, basic layout."""
from __future__ import annotations

from pathlib import Path
from unittest import mock

import mongomock
import pytest
from pymongo.errors import ServerSelectionTimeoutError

import database.mongo as dm
from dashboard import data_access as da
from database import queries as q
from database.mongo import AGG_MONTHLY, COMPLAINTS, QUALITY_REPORTS, SERVING_METADATA
from tests.test_mongo import agg, complaint

@pytest.fixture(autouse=True)
def clear_streamlit_cache():
    import streamlit as st
    st.cache_resource.clear()
    yield


APP = str(Path(__file__).resolve().parents[1] / "dashboard" / "app.py")


@pytest.fixture
def client():
    c = mongomock.MongoClient(tz_aware=True)
    db = c["cfpb"]
    db[AGG_MONTHLY].insert_many([agg("2024-01", "CA", 10, 8, 1), agg("2024-02", "TX", 5, 5, 0),
                                 agg("2024-03", None, 2, 1, 1)])
    db[COMPLAINTS].insert_many([complaint(i) for i in range(1, 6)])
    db[SERVING_METADATA].insert_one({"_id": "latest", "curated_run_id": "spark-1", "curated_count": 5,
                                     "latest_date_received": "2024-03-15", "quality_status": "passed",
                                     "serving_refreshed_at": "2026-12-01T10:00:00+00:00"})
    db[QUALITY_REPORTS].insert_one({"_id": "spark-1", "checks": [], "reconciliation": {"balanced": True},
                                    "completeness": {}})
    return c


def test_empty_selection_returns_empty_frames(client):
    db = client["cfpb"]
    f = q.Filters(states=["NY"])
    assert da.trend(db, f).empty
    assert da.issues(db, f).empty
    assert da.companies(db, f, total=0).empty


def test_missing_category_is_labelled_and_selectable(client):
    db = client["cfpb"]
    assert q.MISSING_LABEL in da.filter_options(db)["states"]
    st = da.states(db, q.Filters(states=[q.MISSING_LABEL]))
    assert st["state"].tolist() == [q.MISSING_LABEL] and st["complaints"].tolist() == [2]


def test_partial_period_is_marked(client):
    t = da.mark_partial(da.trend(client["cfpb"], q.Filters()), "2024-03-15", "Month")
    assert t.loc[t["period"] == "2024-03", "partial"].item() is True
    assert not t.loc[t["period"] == "2024-01", "partial"].item()


def _run_app(client):
    from streamlit.testing.v1 import AppTest
    with mock.patch.object(dm, "get_client", lambda settings=None: client):
        return AppTest.from_file(APP, default_timeout=60).run()


def test_basic_layout(client):
    at = _run_app(client)
    assert not at.exception
    assert len(at.tabs) == 5
    labels = [m.label for m in at.metric]
    assert "Complaints (distinct IDs)" in labels and "Latest complaint date in data" in labels
    assert at.metric[labels.index("Complaints (distinct IDs)")].value == "17"
    assert any("Limitations" in e.label for e in at.expander)


def test_invalid_date_range_shows_error(client):
    from streamlit.testing.v1 import AppTest
    with mock.patch.object(dm, "get_client", lambda settings=None: client):
        at = AppTest.from_file(APP, default_timeout=60).run()
        at.sidebar.selectbox[0].set_value("2024-03")
        at.sidebar.selectbox[1].set_value("2024-01")
        at.run()
    assert any("Invalid date range" in e.value for e in at.error)


def test_database_unavailable_shows_friendly_error():
    class DownClient:
        def __init__(self):
            self.admin = self

        def command(self, *_):
            raise ServerSelectionTimeoutError("no server")

    from streamlit.testing.v1 import AppTest
    with mock.patch.object(dm, "get_client", lambda settings=None: DownClient()):
        at = AppTest.from_file(APP, default_timeout=60).run()
    assert not at.exception
    assert any("database is currently unavailable" in e.value for e in at.error)
