"""Collector tests: known date window, pagination, timeout/HTTP failure, empty response, repeated request."""
from __future__ import annotations

import json
from datetime import date

import pytest
import requests

from ingestion.api_collector import HWM_KEY, CfpbApiClient, Collector, CollectorError, build_params, split_windows
from tests.fixtures.generate_fixtures import api_response, build_api_records


class FakeResponse:
    def __init__(self, payload=None, status=200):
        self.status_code = status
        self.content = json.dumps(payload or {}).encode()


class FakeSession:
    """Serves records for the requested window with size/frm paging; can inject failures."""

    def __init__(self, records, failures=None):
        self.records = records
        self.failures = list(failures or [])
        self.calls = []

    def get(self, url, params, timeout):
        self.calls.append(dict(params))
        if self.failures:
            failure = self.failures.pop(0)
            if failure == "timeout":
                raise requests.Timeout("simulated timeout")
            return FakeResponse({}, status=failure)
        lo, hi = params["date_received_min"], params["date_received_max"]
        matching = [r for r in self.records if lo <= r["Date received"] <= hi]
        page = matching[params["frm"]: params["frm"] + params["size"]]
        return FakeResponse(api_response(page, total=len(matching)))


def make_collector(store, settings, session):
    return Collector(store, settings, CfpbApiClient(settings, session=session, sleep=lambda s: None))


def test_build_params_known_window():
    p = build_params(["Mortgage"], date(2026, 11, 1), date(2026, 11, 7), 100, 200)
    assert p["date_received_min"] == "2026-11-01" and p["date_received_max"] == "2026-11-07"
    assert p["size"] == 100 and p["frm"] == 200 and p["product"] == ["Mortgage"]
    assert "format" not in p  # the live API returns 404 for format=json


def test_split_windows_inclusive_and_bounded():
    w = split_windows(date(2026, 11, 1), date(2026, 11, 16), 7)
    assert w == [(date(2026, 11, 1), date(2026, 11, 7)), (date(2026, 11, 8), date(2026, 11, 14)),
                 (date(2026, 11, 15), date(2026, 11, 16))]


def test_pagination_collects_all_records_and_stores_raw(store, settings):
    records = build_api_records(n=25, end=date(2026, 11, 7))
    session = FakeSession(records)
    log = make_collector(store, settings, session).run(date(2026, 10, 20), date(2026, 11, 7))
    assert log["status"] == "success"
    assert log["record_count"] == 25
    assert log["pagination"]["pages"] >= 3  # page size 10
    assert all(store.exists(p) for p in log["raw_paths"])
    assert store.get_json(HWM_KEY)["high_water_mark"] == "2026-11-07"


def test_timeout_is_retried(store, settings):
    session = FakeSession(build_api_records(n=5, end=date(2026, 11, 5)), failures=["timeout", 503])
    log = make_collector(store, settings, session).run(date(2026, 11, 1), date(2026, 11, 5))
    assert log["status"] == "success"
    assert log["retry_count"] == 2


def test_http_failure_after_max_retries_does_not_advance_hwm(store, settings):
    store.put_json(HWM_KEY, {"high_water_mark": "2026-10-31"})
    session = FakeSession([], failures=[500] * (settings.api_max_retries + 1))
    log = make_collector(store, settings, session).run(date(2026, 11, 1), date(2026, 11, 5))
    assert log["status"] == "failed"
    assert log["retry_count"] == settings.api_max_retries
    assert store.get_json(HWM_KEY)["high_water_mark"] == "2026-10-31"


def test_client_error_is_not_retried(settings):
    session = FakeSession([], failures=[404])
    client = CfpbApiClient(settings, session=session, sleep=lambda s: None)
    with pytest.raises(CollectorError):
        client.fetch({"frm": 0})
    assert len(session.calls) == 1


def test_empty_response_is_success_empty_not_failure(store, settings):
    log = make_collector(store, settings, FakeSession([])).run(date(2026, 11, 1), date(2026, 11, 3))
    assert log["status"] == "success"
    assert log["record_count"] == 0
    assert log["windows"][0]["status"] == "success_empty"
    assert len(log["raw_paths"]) == 1  # the empty response is still preserved


def test_incremental_window_uses_hwm_minus_overlap(store, settings):
    store.put_json(HWM_KEY, {"high_water_mark": "2026-11-10"})
    start, end, hwm = make_collector(store, settings, FakeSession([])).plan_window(None, None, today=date(2026, 11, 20))
    assert hwm == date(2026, 11, 10)
    assert start == date(2026, 11, 7)  # overlap 3 days in tests
    assert end == date(2026, 11, 20)


def test_repeated_request_is_idempotent_for_state(store, settings):
    records = build_api_records(n=12, end=date(2026, 11, 7))
    c = make_collector(store, settings, FakeSession(records))
    first = c.run(date(2026, 11, 1), date(2026, 11, 7))
    second = make_collector(store, settings, FakeSession(records)).run(date(2026, 11, 1), date(2026, 11, 7))
    assert first["record_count"] == second["record_count"]
    assert first["run_id"] != second["run_id"]  # separate raw objects, never overwritten
    assert store.get_json(HWM_KEY)["high_water_mark"] == "2026-11-07"


def test_window_larger_than_result_limit_is_split(store, settings, monkeypatch):
    monkeypatch.setenv("API_MAX_RESULT_WINDOW", "8")
    from config.settings import get_settings
    s = get_settings()
    records = build_api_records(n=12, end=date(2026, 11, 7))
    log = make_collector(store, s, FakeSession(records)).run(date(2026, 10, 20), date(2026, 11, 7))
    assert log["status"] == "success"
    assert any(w["status"] == "split" for w in log["windows"])
    assert log["record_count"] == 12
