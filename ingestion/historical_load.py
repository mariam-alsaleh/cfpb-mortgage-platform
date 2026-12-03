"""Historical (full) load of the CFPB Consumer Complaint Database.

Downloads the official full CSV ZIP, preserves the original archive and an
extracted copy in a dated raw location (never overwriting earlier downloads),
and writes a manifest with source URL, timestamp, sizes, checksums and record
count.

Usage:
  python -m ingestion.historical_load                       # download official ZIP
  python -m ingestion.historical_load --from-file tests/fixtures/sample_complaints.csv
"""
from __future__ import annotations

import argparse
import csv
import logging
import sys
import tempfile
import time
import zipfile
from pathlib import Path

import requests

from config.settings import get_settings
from ingestion.runlog import iso_now, new_run_id, run_log_key, setup_logging, utc_now
from ingestion.storage import BaseStore, get_store, sha256_file

log = logging.getLogger("historical_load")
csv.field_size_limit(sys.maxsize)


def download(url: str, dest: Path, timeout: float, max_retries: int, backoff: float) -> dict:
    """Stream a large file to disk with bounded retries."""
    attempt = 0
    while True:
        try:
            with requests.get(url, stream=True, timeout=timeout) as resp:
                resp.raise_for_status()
                with open(dest, "wb") as fh:
                    for chunk in resp.iter_content(chunk_size=8 * 1024 * 1024):
                        fh.write(chunk)
            return {"http_status": resp.status_code, "retries": attempt}
        except (requests.Timeout, requests.ConnectionError, requests.HTTPError) as exc:
            attempt += 1
            if attempt > max_retries:
                raise RuntimeError(f"Download failed after {max_retries} retries: {exc}") from exc
            wait = backoff * (2 ** (attempt - 1))
            log.warning("Download attempt %s failed (%s); retrying in %.0fs", attempt, exc, wait)
            time.sleep(wait)


def count_csv_records(path: Path) -> tuple[int, list[str]]:
    """Count data rows with a real CSV parser (narratives contain newlines)."""
    with open(path, newline="", encoding="utf-8", errors="replace") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        count = sum(1 for _ in reader)
    return count, header


def run(store: BaseStore, source_url: str, from_file: str | None = None) -> dict:
    settings = get_settings()
    run_id = new_run_id("full")
    ingest_date = utc_now().strftime("%Y-%m-%d")
    prefix = f"raw/cfpb/full_load/ingest_date={ingest_date}/run_id={run_id}"
    started = iso_now()
    run_log = {"run_id": run_id, "kind": "full_load", "started_at": started, "status": "running"}
    log.info("Starting historical load %s", run_id)

    try:
        with tempfile.TemporaryDirectory(dir=_tmp_dir(settings.work_dir)) as tmp:
            tmp = Path(tmp)
            zip_path = tmp / "complaints.csv.zip"
            if from_file:
                source = Path(from_file)
                source_url_used = f"file://{source.resolve()}"
                if source.suffix == ".zip":
                    zip_path.write_bytes(source.read_bytes())
                else:  # wrap a CSV (dev sample) in a zip so the layout matches the official archive
                    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
                        zf.write(source, arcname="complaints.csv")
                download_info = {"http_status": None, "retries": 0}
            else:
                source_url_used = source_url
                log.info("Downloading %s", source_url)
                download_info = download(
                    source_url, zip_path, timeout=300, max_retries=settings.api_max_retries,
                    backoff=settings.api_backoff_seconds,
                )

            with zipfile.ZipFile(zip_path) as zf:
                members = [m for m in zf.namelist() if m.lower().endswith(".csv")]
                if not members:
                    raise ValueError("Archive contains no CSV file")
                zf.extract(members[0], tmp)
                csv_path = tmp / members[0]

            record_count, header = count_csv_records(csv_path)
            files = []
            for local, name in ((zip_path, "complaints.csv.zip"), (csv_path, "complaints.csv")):
                key = f"{prefix}/{name}"
                store.put_file(key, local)
                files.append({
                    "key": key,
                    "size_bytes": local.stat().st_size,
                    "sha256": sha256_file(local),
                    "record_count": record_count if name.endswith(".csv") else None,
                })
                log.info("Stored %s", key)

        manifest = {
            "run_id": run_id,
            "source_url": source_url_used,
            "ingest_date": ingest_date,
            "ingested_at": iso_now(),
            "files": files,
            "csv_columns": header,
            "record_count": record_count,
            "http": download_info,
        }
        store.put_json(f"{prefix}/manifest.json", manifest)
        # pointer used by the Spark job to find the latest full load
        store.put_json("state/latest_full_load.json", {"run_id": run_id, "prefix": prefix,
                                                       "csv_key": f"{prefix}/complaints.csv",
                                                       "record_count": record_count})
        run_log.update(status="success", finished_at=iso_now(), manifest_key=f"{prefix}/manifest.json",
                       record_count=record_count, raw_paths=[f["key"] for f in files])
        log.info("Historical load complete: %s records", record_count)
        return manifest
    except Exception as exc:
        run_log.update(status="failed", finished_at=iso_now(), error=str(exc))
        log.exception("Historical load failed")
        raise
    finally:
        store.put_json(run_log_key("full_load", run_id), run_log)


def _tmp_dir(work_dir: str) -> str | None:
    path = Path(work_dir)
    try:
        path.mkdir(parents=True, exist_ok=True)
        return str(path)
    except OSError:
        return None


def main(argv: list[str] | None = None) -> None:
    setup_logging()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source-url", default=get_settings().csv_url)
    parser.add_argument("--from-file", help="Use a local .zip or .csv instead of downloading (dev sample)")
    args = parser.parse_args(argv)
    manifest = run(get_store(), args.source_url, args.from_file)
    print(f"run_id={manifest['run_id']} records={manifest['record_count']}")


if __name__ == "__main__":
    main()
