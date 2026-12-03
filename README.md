# Public Banking Complaints Data Platform — Option 3: Mortgages

020IABDM2 Big Data Frameworks — class project.

A small data platform that turns the public **CFPB Consumer Complaint Database** into evidence about
**mortgage** complaints: the mix of issues, long-term trends, patterns by state and response timeliness.
It loads the official historical archive, collects updates from the CFPB API on a schedule, preserves the
source data in MinIO, processes it with Apache Spark, serves it from MongoDB and presents it in Streamlit.

> **Project question:** How can a small data engineering team turn public complaint records into useful
> evidence while making clear what those records can and cannot tell us?

---

## 1. Architecture

```mermaid
flowchart LR
    subgraph Sources
        CSV[CFPB full CSV ZIP]
        API[CFPB Complaint API]
    end
    subgraph Collection["Collection (Python)"]
        HL[historical_load.py]
        AC[api_collector.py<br/>windows, paging, retries,<br/>high-water mark]
        SCH[scheduler.py<br/>every 24 h]
    end
    subgraph MinIO["MinIO object storage"]
        RAW[(raw/ + manifests + logs/)]
        CUR[(curated/ + quality/ + quarantine/)]
    end
    SP[Spark job<br/>validate, clean, filter,<br/>deduplicate, aggregate]
    subgraph Mongo["MongoDB serving layer"]
        C1[(complaints)]
        C2[(agg_monthly)]
        C3[(pipeline_runs, quality_reports,<br/>serving_metadata)]
    end
    DASH[Streamlit dashboard]
    AN[analytics/analysis.py]

    CSV --> HL --> RAW
    API --> AC --> RAW
    SCH --> AC
    RAW --> SP --> CUR --> LOAD[load_mongo.py] --> Mongo
    Mongo --> DASH
    Mongo --> AN
```

| Layer | Tool | Code | Evidence produced |
|---|---|---|---|
| Collection | Python (requests) | `ingestion/` | run logs, request parameters, retry counts, high-water mark |
| Raw storage | MinIO | `ingestion/storage.py` | dated raw objects, manifests with SHA-256 and record counts |
| Processing & curation | PySpark 3.5 | `processing/` | curated Parquet, quarantine, quality report, reconciliation |
| Serving storage | MongoDB 7 | `database/` | collections, unique + secondary indexes, example queries, index benchmark |
| Analysis | pandas + MongoDB aggregations | `analytics/` | CSV outputs and generated findings summary |
| Visualisation | Streamlit + Plotly | `dashboard/` | 5 views, filters, freshness and limitations |
| Operations | Docker Compose, GitHub | root, `tests/` | tests, Makefile, this guide |

Design decisions (details in [docs/architecture.md](docs/architecture.md)):

* **Two entry paths, one curated schema.** CSV headers and API field names are mapped to one canonical
  schema (`processing/schema.py`) before any transformation.
* **The Spark job rebuilds the curated snapshot from the raw layer on every run.** Deduplication by
  Complaint ID happens every time, so reruns and replays cannot inflate counts.
* **The multi-GB CSV is parsed once.** The mortgage rows of each full load are cached in
  `curated/_staging/full_load/run_id=<id>/`.
* **Spark runs in local mode inside the app container.** One process is enough for the mortgage
  scope (hundreds of thousands of rows) and avoids running a cluster on a laptop. MinIO objects are copied
  to a work volume for Spark to read, which avoids extra Hadoop-S3 jars.

### Storage layout (MinIO bucket `cfpb-platform`)

```
raw/cfpb/full_load/ingest_date=YYYY-MM-DD/run_id=<id>/complaints.csv.zip   original archive
raw/cfpb/full_load/ingest_date=YYYY-MM-DD/run_id=<id>/complaints.csv       extracted copy
raw/cfpb/full_load/ingest_date=YYYY-MM-DD/run_id=<id>/manifest.json        URL, time, sizes, sha256, count
raw/cfpb/api/ingest_date=YYYY-MM-DD/run_id=<id>/window=<from>_<to>/response_<page>.json
curated/complaints/option=3/year=YYYY/month=MM/*.parquet
curated/aggregates/agg_monthly/option=3/*.parquet
quarantine/run_id=<id>/*.parquet                                            rejected records + reasons
quality/run_id=<id>/quality_report.json
logs/<full_load|api|spark|mongo_load>/run_id=<id>/run_log.json
state/api_high_water_mark.json, state/latest_full_load.json, state/latest_curated.json
```

---

## 2. Scope (Option 3 — Mortgages)

* **In scope:** CFPB product `Mortgage`, all sub-products, all issues (`config/option.json`).
* **Excluded:** Debt-collection complaints with sub-product *Mortgage debt* (a different domain).
* **Raw archive vs analysis scope:** the full archive (all products) is kept in the raw layer.
  Only mortgage rows are curated. API requests ask for `product=Mortgage` only.
* **Analytical categories:** `sub_product_group` and `issue_group` link the old (before April 2017) and
  current CFPB labels. Original labels are always kept.
* **Analytical questions:** see [docs/analytical_questions.md](docs/analytical_questions.md).
  Q2 and Q4 are the two questions declared in advance for the demonstration.

---

## 3. Prerequisites

* Docker Desktop 4.x with **at least 6 GB of memory** allocated (Settings → Resources).
* About **25 GB of free disk** for the full historical load. The archive is several GB compressed and
  larger once extracted. The synthetic sample needs almost nothing.
* Works on Intel and Apple Silicon. All images are multi-architecture.
* For local development without Docker: Python 3.11, Java 17 and `pip install -r requirements.txt`.

---

## 4. Setup

```bash
git clone <repo-url> cfpb-mortgage-platform && cd cfpb-mortgage-platform
cp config/.env.example .env        # then edit the MinIO user/password placeholders
docker compose up -d --build       # minio, mongodb, scheduler, dashboard
docker compose ps                  # minio and mongodb should be "healthy"
```

| Service | URL |
|---|---|
| Dashboard | http://localhost:8501 |
| MinIO console | http://localhost:9001 (user/password from `.env`) |
| MongoDB | `mongodb://localhost:27017` (e.g. MongoDB Compass) |

### Quick start with the synthetic sample (2 minutes)

```bash
make sample      # full step (sample CSV) -> Spark -> MongoDB
```
Open the dashboard. The sample is **synthetic** (fictional companies) and contains deliberately bad
records: an invalid date, a missing ID, a duplicate ID, a negative interval, an invalid state and an
invalid timely flag. They show that the quality checks work.

### Full historical load (run before the demo, it takes time)

```bash
make full-load   # downloads complaints.csv.zip, stores archive + extracted CSV + manifest
make process     # first run parses the full CSV and caches mortgage rows (can take 20-40 min)
make load
```

`make reset` deletes all volumes. Run it before `make full-load` if you used the synthetic sample, so
sample rows don't mix with real ones.

---

## 5. Commands

| Command | What it does |
|---|---|
| `make pipeline` | collect (from high-water mark) → process → load — the scheduled job |
| `make demo-collect START=2026-11-20 END=2026-11-22` | bounded manual API window (live demo) |
| `make replay` | process + load again without collecting: counts must not change |
| `make analysis` | writes `analytics/outputs/*.csv` and `findings.md` |
| `make queries` | runs the example aggregation queries → `docs/example_query_results.json` |
| `make benchmark` | index before/after comparison → `docs/index_benchmark.md` |
| `make test` | full test suite inside the container |
| `make logs` | follow scheduler and dashboard logs |
| `make down` / `make reset` | stop / stop and delete all data |

Without `make`, use `docker compose run --rm pipeline python -m <module>`, for example
`python -m ingestion.api_collector --start 2026-11-20 --end 2026-11-22`.

---

## 6. Schedule and incremental logic

* The `scheduler` service runs `collect → process → load` every `SCHEDULE_HOURS` (default 24). Set
  `SCHEDULER_RUN_ON_START=true` in `.env` to run immediately on start-up.
* **Date field:** `date_received`. Windows are `API_WINDOW_DAYS` long (inclusive bounds). Pages are
  fetched with `size` + `frm`, sorted by `created_date_asc`. A window with more than 10,000 results is
  split in half (Elasticsearch offset limit).
* **High-water mark:** `state/api_high_water_mark.json` holds the last fully collected day. It is
  advanced only when every window in the run succeeded.
* **Overlap:** the next run starts `API_OVERLAP_DAYS` (default 30) before the high-water mark. CFPB
  publishes a complaint only after the company responds or after 15 days. Complaints received
  recently therefore keep appearing for some weeks, and the overlap picks these late arrivals up.
* **Duplicates:** the same Complaint ID can arrive from the full load, several API runs and overlaps. Spark
  keeps the **most recently ingested version** (CFPB updates records, for example the company response).
  Ties go to the API over the full load, then the latest raw path, then a hash, so the result is
  deterministic.
* **Limitation:** the overlap cannot see revisions to records older than the overlap window. Re-running the
  full load (e.g. monthly) reconciles those. The newest full load always becomes the baseline.

Details: [docs/ingestion.md](docs/ingestion.md).

---

## 7. Data quality and reconciliation

Thresholds are defined in `config/quality_thresholds.json` **before** results are interpreted:

* **Stop the run (curated output is not published):** a duplicate or missing Complaint ID in the
  curated output, an invalid `date_received`, or an unbalanced reconciliation.
* **Warning:** rejected rate, missing or invalid state, missing ZIP, invalid timely flag, negative
  intervals, freshness.

Every Spark run writes `quality/run_id=<id>/quality_report.json`. It covers uniqueness, completeness
(with *not applicable* for sub-issues), validity with examples, consistency (label mappings across years),
freshness and reconciliation:

```
input = filtered_out_of_scope + rejected + duplicates_removed + curated
```

After loading, `load_mongo.py` checks that MongoDB holds exactly the curated count. The dashboard's
*Data quality* tab shows the checks and the reconciliation. See [docs/data_quality.md](docs/data_quality.md).

---

## 8. MongoDB serving layer

| Collection | Grain | Key / indexes |
|---|---|---|
| `complaints` | one curated complaint | `_id` = `complaint_id`, unique index `uniq_complaint_id`; `{date_received}`, `{sub_product,date_received}`, `{state,date_received}`, `{issue,date_received}`, `{company,date_received}` |
| `agg_monthly` | month × sub-product × issue × state × channel × response | `{year_month}`, `{sub_product,year_month}`, `{state,year_month}`, `{issue,year_month}` |
| `pipeline_runs`, `quality_reports`, `serving_metadata` | run / report / latest | `_id` = run id |

Dates are stored as BSON `Date` (UTC midnight). Loads use bulk `ReplaceOne(upsert=True)`. Aggregates
are swapped in atomically with `renameCollection`. Schema, the example queries and the index benchmark
are in [docs/mongodb.md](docs/mongodb.md).

---

## 9. Testing

```bash
make test                     # or: pytest -q   (needs Java 17 locally)
```

| Area | File | Examples |
|---|---|---|
| Collector | `tests/test_collector.py` | known window, pagination, timeout + 503 retry, HTTP failure keeps high-water mark, empty response, repeated request, window split |
| Spark transformation | `tests/test_spark_transform.py` | invalid/future dates, date formats, missing tokens, domain filter, historical labels, duplicate IDs, intervals |
| Data quality | `tests/test_quality.py` | known bad records detected, duplicate IDs fail the gate, reconciliation, not-applicable sub-issues, freshness |
| MongoDB | `tests/test_mongo.py` | idempotent upserts, unique index, aggregate correctness, filters, company/sub-issue queries |
| Dashboard | `tests/test_dashboard.py` | empty selection, invalid date range, missing category, database unavailable, layout |
| Storage | `tests/test_storage.py` | MinIO/S3 backend (moto) and local backend round-trip |
| End to end | `tests/test_end_to_end.py` | sample → raw → Spark → MongoDB with counts reconciled, replay not inflated |

The MongoDB tests use `mongomock`. Run `make benchmark` against the real server for the `explain()`
evidence. Defects found and corrected: [docs/testing.md](docs/testing.md).

---

## 10. Recovery

| Situation | What to do |
|---|---|
| API run failed (network, CFPB down) | Nothing is lost: the high-water mark did not move. The next scheduled run, or `make collect`, resumes from it. Failed runs are in `logs/api/`. |
| Spark quality gate failed | Curated output and MongoDB are unchanged (the previous snapshot stays live). Read `quality/run_id=<id>/quality_report.json` → `failed_checks`, fix, `make process`. |
| MongoDB data lost/corrupted | `docker compose up -d mongodb && make load`. MongoDB is fully rebuilt from the curated layer. |
| Curated layer lost | `make process`. It is rebuilt from the raw layer. |
| Start from scratch | `make reset && make up && make full-load && make pipeline`. |
| Dashboard shows "database unavailable" | `docker compose ps`. Restart with `docker compose up -d mongodb dashboard`. |

---

## 11. Troubleshooting

* **`.env` not found:** run `cp config/.env.example .env` in the repository root.
* **MinIO unhealthy:** the password must be at least 8 characters.
* **Spark `OutOfMemoryError` on the full CSV:** raise Docker memory and set `SPARK_DRIVER_MEMORY=4g` in `.env`.
* **API returns 404:** don't add a `format` parameter. The API returns JSON by default.
* **API slow or failing during a demo:** use `make replay` on already collected raw responses.
* **Port already in use (8501/9000/9001/27017):** stop the other program or change the left side of the
  port mapping in `docker-compose.yml`.
* **MinIO image:** `minio/minio` is no longer on Docker Hub, so the compose file pulls
  `quay.io/minio/minio:latest`. After the first successful pull, pin it for reproducibility:
  `docker image inspect quay.io/minio/minio:latest --format '{{index .RepoDigests 0}}'`, then put that
  digest in `docker-compose.yml`.
* **Apple Silicon:** all images are multi-arch. If a build fails, run `docker compose build --no-cache`.

---

## 12. Repository layout

```
ingestion/   collector, historical load, storage, scheduler, pipeline runner
processing/  Spark job, transformations, schema, data quality
database/    MongoDB loader, indexes, queries, example queries, index benchmark
analytics/   reproducible analysis + outputs/
dashboard/   Streamlit app + data access
tests/       pytest suite + synthetic fixtures
config/      settings, option scope/mappings, quality thresholds, .env.example
docs/        architecture, ingestion, data dictionary, quality, MongoDB, testing, team workflow
```

## 13. Team and roles

| Role | Member (GitHub account) | Main folders |
|---|---|---|
| Data acquisition lead + Database lead | Account A | `ingestion/`, `database/` |
| Data engineering lead | Account B | `processing/`, Spark and quality tests |
| Analytics lead + Visualisation and delivery lead | Account C | `analytics/`, `dashboard/`, deployment, docs |

Workflow (branches, pull requests, reviews): [docs/git_workflow.md](docs/git_workflow.md).
Every member keeps a contribution log ([docs/contribution_log_template.md](docs/contribution_log_template.md)).

## 14. Data source and licence

CFPB Consumer Complaint Database, published under CC0. The data are **published complaints**, not
all customers or experiences. See the limitations in the dashboard and in
[docs/data_dictionary.md](docs/data_dictionary.md).
