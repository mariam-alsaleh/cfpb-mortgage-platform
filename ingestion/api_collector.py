"""Scheduled incremental collector for the CFPB Complaint Database API.

Design (see docs/ingestion.md):
  * Date field: `date_received`. Requests use bounded windows
    [date_received_min, date_received_max] (both inclusive), API_WINDOW_DAYS long.
  * Pagination: sorted by `created_date_asc`; each next page is requested with
    `search_after=<sort value>_<complaint id>` of the previous page's last hit
    (the live API does not page with `frm` alone: it kept returning the first
    page). Records are counted by unique Complaint ID; a window that ends with
    fewer unique records than the API reports fails the run. A window whose
    total exceeds API_MAX_RESULT_WINDOW is split in half recursively.
  * Every response body is stored in raw storage *before* it is parsed.
  * Timeouts, connection errors, HTTP 429 and 5xx are retried with exponential
    backoff up to API_MAX_RETRIES; other HTTP errors fail immediately.
  * A successful empty window (total = 0) is recorded as `success_empty`,
    which is different from a failed request.
  * High-water mark (state/api_high_water_mark.json) = last date_received day
    fully collected. It advances only after every window in the run succeeded.
  * The next run starts API_OVERLAP_DAYS before the high-water mark. CFPB
    publishes a complaint only after the company responds or after 15 days, so
    complaints received recently keep appearing for some weeks; the overlap
    picks these late arrivals up. Duplicates are removed downstream by
    Complaint ID (Spark), so overlap never inflates counts.

Usage:
  python -m ingestion.api_collector                         # from high-water mark to today
  python -m ingestion.api_collector --start 2026-11-20 --end 2026-11-22   # bounded manual window
"""
from __future__ import annotations

import argparse
import json
import logging
import time
from dataclasses import dataclass, field
from datetime import date, timedelta

import requests

from config.settings import Settings, get_settings, load_option_config
from ingestion.runlog import iso_now, new_run_id, run_log_key, setup_logging, utc_now
from ingestion.storage import BaseStore, get_store, sha256_bytes

log = logging.getLogger("api_collector")
HWM_KEY = "state/api_high_water_mark.json"
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class CollectorError(RuntimeError):
    pass


@dataclass
class FetchResult:
    body: bytes
    status_code: int
    retries: int


@dataclass
class WindowResult:
    start: str
    end: str
    status: str = "pending"
    total_reported: int | None = None
    records: int = 0
    pages: int = 0
    retries: int = 0
    raw_paths: list[str] = field(default_factory=list)
    error: str | None = None


class CfpbApiClient:
    def __init__(self, settings: Settings, session: requests.Session | None = None, sleep=time.sleep):
        self.settings = settings
        self.session = session or requests.Session()
        self.sleep = sleep

    def fetch(self, params: dict) -> FetchResult:
        retries = 0
        while True:
            try:
                resp = self.session.get(self.settings.api_url, params=params,
                                        timeout=self.settings.api_timeout_seconds)
                if resp.status_code in RETRYABLE_STATUS:
                    raise requests.HTTPError(f"retryable HTTP {resp.status_code}", response=resp)
                if resp.status_code >= 400:
                    raise CollectorError(f"HTTP {resp.status_code} for params {params}")
                return FetchResult(body=resp.content, status_code=resp.status_code, retries=retries)
            except (requests.Timeout, requests.ConnectionError, requests.HTTPError) as exc:
                retries += 1
                if retries > self.settings.api_max_retries:
                    err = CollectorError(f"Request failed after {self.settings.api_max_retries} retries: {exc}")
                    err.retries = self.settings.api_max_retries
                    raise err from exc
                wait = self.settings.api_backoff_seconds * (2 ** (retries - 1))
                log.warning("Request failed (%s); retry %s/%s in %.1fs", exc, retries,
                            self.settings.api_max_retries, wait)
                self.sleep(wait)


def build_params(products: list[str], start: date, end: date, size: int, frm: int,
                 search_after: str | None = None) -> dict:
    params = {
        "product": products,
        "date_received_min": start.isoformat(),
        "date_received_max": end.isoformat(),
        "size": size,
        "frm": frm,
        "sort": "created_date_asc",
        "no_aggs": "true",
    }
    if search_after:
        params["search_after"] = search_after
    return params


def cursor_from(hit: dict) -> str | None:
    """The API pages with Elasticsearch search_after: '<sort value>_<complaint id>' of the last hit."""
    sort = hit.get("sort")
    if not sort:
        return None
    return "_".join(str(v) for v in sort)


def split_windows(start: date, end: date, days: int) -> list[tuple[date, date]]:
    windows = []
    cursor = start
    while cursor <= end:
        w_end = min(cursor + timedelta(days=days - 1), end)
        windows.append((cursor, w_end))
        cursor = w_end + timedelta(days=1)
    return windows


def read_high_water_mark(store: BaseStore) -> date | None:
    if not store.exists(HWM_KEY):
        return None
    return date.fromisoformat(store.get_json(HWM_KEY)["high_water_mark"])


class Collector:
    def __init__(self, store: BaseStore, settings: Settings | None = None, client: CfpbApiClient | None = None):
        self.store = store
        self.settings = settings or get_settings()
        self.client = client or CfpbApiClient(self.settings)
        self.products = load_option_config()["filters"]["products"]

    def plan_window(self, start: date | None, end: date | None, today: date | None = None) -> tuple[date, date, date | None]:
        today = today or utc_now().date()
        hwm = read_high_water_mark(self.store)
        if start is None:
            if hwm is None:
                start = date.fromisoformat(self.settings.api_initial_start)
            else:
                start = hwm - timedelta(days=self.settings.api_overlap_days)
        end = end or today
        if end < start:
            raise CollectorError(f"Invalid window: end {end} is before start {start}")
        return start, end, hwm

    def _collect_window(self, run_id: str, prefix: str, w: WindowResult) -> list[WindowResult]:
        """Collect one window; returns the list of (possibly split) window results."""
        start, end = date.fromisoformat(w.start), date.fromisoformat(w.end)
        size = self.settings.api_page_size
        frm, page, search_after = 0, 0, None
        seen: set[str] = set()
        max_pages = self.settings.api_max_result_window // size + 5
        while True:
            params = build_params(self.products, start, end, size, frm, search_after)
            result = self.client.fetch(params)
            w.retries += result.retries
            key = f"{prefix}/window={w.start}_{w.end}/response_{page:04d}.json"
            self.store.put_bytes(key, result.body)  # preserve raw response before parsing
            w.raw_paths.append(key)
            payload = json.loads(result.body)
            total = int(payload["hits"]["total"]["value"])
            hits = payload["hits"]["hits"]
            w.total_reported = total
            if page == 0 and total > self.settings.api_max_result_window:
                if start == end:
                    raise CollectorError(f"Single day {start} has {total} results; exceeds result window")
                # too large for offset paging: discard and split the window in two
                self.store.put_json(key.replace(".json", ".split.json"),
                                    {"reason": "result window exceeded", "total": total})
                mid = start + (end - start) // 2
                left = WindowResult(start.isoformat(), mid.isoformat())
                right = WindowResult((mid + timedelta(days=1)).isoformat(), end.isoformat())
                w.status = "split"
                return [w] + self._collect_window(run_id, prefix, left) + self._collect_window(run_id, prefix, right)
            w.pages += 1
            page_ids = [str(h.get("_id") or h.get("_source", {}).get("complaint_id")) for h in hits]
            new_ids = [i for i in page_ids if i not in seen]
            seen.update(new_ids)
            w.records += len(new_ids)
            if not hits or len(seen) >= total:
                break
            if not new_ids:
                log.warning("Window %s-%s: page %s returned no new records; stopping", w.start, w.end, page)
                break
            if page >= max_pages:
                log.warning("Window %s-%s: stopped at the page limit (%s)", w.start, w.end, max_pages)
                break
            frm += len(hits)
            search_after = cursor_from(hits[-1])
            page += 1
        w.status = "success" if w.records else "success_empty"
        if w.records < (w.total_reported or 0):
            # never treat a partial window as collected: the run fails and the high-water mark stays put
            w.status = "incomplete"
            raise CollectorError(f"Window {w.start}..{w.end}: collected {w.records} unique records "
                                 f"but the API reported {w.total_reported}")
        return [w]

    def run(self, start: date | None = None, end: date | None = None) -> dict:
        run_id = new_run_id("api")
        ingest_date = utc_now().strftime("%Y-%m-%d")
        prefix = f"raw/cfpb/api/ingest_date={ingest_date}/run_id={run_id}"
        manual = start is not None or end is not None
        start, end, hwm_before = self.plan_window(start, end)
        run_log = {
            "run_id": run_id, "kind": "api", "started_at": iso_now(), "status": "running",
            "endpoint": self.settings.api_url, "manual_window": manual,
            "parameters": {"product": self.products, "size": self.settings.api_page_size,
                           "sort": "created_date_asc", "window_days": self.settings.api_window_days,
                           "overlap_days": self.settings.api_overlap_days,
                           "max_retries": self.settings.api_max_retries},
            "date_field": "date_received", "date_window": {"start": start.isoformat(), "end": end.isoformat()},
            "high_water_mark_before": hwm_before.isoformat() if hwm_before else None,
            "raw_prefix": prefix,
        }
        windows: list[WindowResult] = []
        log.info("API run %s: date_received %s .. %s", run_id, start, end)
        try:
            for w_start, w_end in split_windows(start, end, self.settings.api_window_days):
                w = WindowResult(w_start.isoformat(), w_end.isoformat())
                try:
                    windows.extend(self._collect_window(run_id, prefix, w))
                except Exception as exc:
                    w.status, w.error = "failed", str(exc)
                    w.retries += getattr(exc, "retries", 0)
                    windows.append(w)
                    raise
            # every window succeeded -> advance the high-water mark
            new_hwm = max(end, hwm_before) if hwm_before else end
            self.store.put_json(HWM_KEY, {"high_water_mark": new_hwm.isoformat(), "run_id": run_id,
                                          "updated_at": iso_now()})
            run_log.update(status="success", high_water_mark_after=new_hwm.isoformat())
        except Exception as exc:
            run_log.update(status="failed", error=str(exc),
                           high_water_mark_after=hwm_before.isoformat() if hwm_before else None)
            log.error("API run %s failed: %s (high-water mark NOT advanced)", run_id, exc)
        finally:
            ok = [w for w in windows if w.status in ("success", "success_empty")]
            run_log.update(
                finished_at=iso_now(),
                windows=[w.__dict__ for w in windows],
                pagination={"pages": sum(w.pages for w in windows), "page_size": self.settings.api_page_size},
                retry_count=sum(w.retries for w in windows),
                raw_paths=[p for w in windows for p in w.raw_paths],
                record_count=sum(w.records for w in ok),
                empty_windows=sum(1 for w in windows if w.status == "success_empty"),
            )
            self.store.put_json(run_log_key("api", run_id), run_log)
        return run_log


def main(argv: list[str] | None = None) -> int:
    setup_logging()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", type=date.fromisoformat, help="date_received_min (YYYY-MM-DD)")
    parser.add_argument("--end", type=date.fromisoformat, help="date_received_max (YYYY-MM-DD)")
    args = parser.parse_args(argv)
    result = Collector(get_store()).run(args.start, args.end)
    print(json.dumps({k: result[k] for k in ("run_id", "status", "date_window", "record_count",
                                              "retry_count", "high_water_mark_after")}, indent=2))
    return 0 if result["status"] == "success" else 1


if __name__ == "__main__":
    raise SystemExit(main())
