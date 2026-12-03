# Architecture and design decisions

## Components and boundaries

| Component | Owns | Does not do |
|---|---|---|
| `ingestion/historical_load.py` | Download the full ZIP, preserve archive + extracted CSV, write the manifest | Any filtering or parsing beyond counting rows |
| `ingestion/api_collector.py` | Bounded API windows, pagination, retries, raw responses, run log, high-water mark | Deduplication (done downstream) |
| `processing/spark_job.py` | Canonical schema, cleaning, scope filter, validation, dedup, enrichment, aggregates, quality report | Serving queries |
| `database/load_mongo.py` | Idempotent load of curated records and aggregates, run metadata | Business rules (taken from curated data as is) |
| `dashboard/` | Read-only presentation of aggregates, freshness and limitations | Writing to any store |
| `analytics/` | Reproducible answers to the five questions | Changing serving data |

Each stage reads only the output of the previous stage, so each can be re-run alone.

## Key decisions

| Decision | Alternatives considered | Reason |
|---|---|---|
| MinIO for raw + curated layers | Local folders | S3-compatible API, versionable buckets, closer to production |
| Raw objects are never overwritten (`run_id` in every path) | One file per day | Two downloads on the same day stay distinct; full provenance |
| Spark rebuilds the curated snapshot each run | Incremental merge into curated | Simple, deterministic, replay-safe; mortgage scope is small enough |
| Cache mortgage rows of each full load (`curated/_staging/`) | Re-parse the CSV every run | The CSV is several GB and is multi-line (not splittable) |
| Spark local mode in the app container | Spark master + workers | A laptop demo needs reliability; the job is single-machine scale |
| Copy MinIO objects to a work volume before Spark reads them | `s3a://` with hadoop-aws jars | Avoids jar downloads at runtime (offline-safe demo) |
| `agg_monthly` aggregate with the dashboard's filter keys | Query complaints for every chart | Filters stay fast; the complaint collection is used only for company and sub-issue views |
| `_id` = Complaint ID + explicit unique index | ObjectId | Natural idempotent upsert; enforces the business key |
| BSON `Date` for `date_received` | String dates | Correct range queries and date operators |
| Atomic aggregate swap (`renameCollection`) | Delete + insert | The dashboard never sees half-refreshed aggregates |

## Data flow and lineage

Every curated record carries `data_source` (`full_load`/`api`), `source_run_id`, `raw_path` (the exact
object it came from), `ingested_at` and `curated_run_id`. A dashboard figure can be traced like this:
dashboard filter → `agg_monthly` (built by Spark run X) → `complaints` documents (`curated_run_id` = X)
→ `raw_path` → raw object + manifest/run log.
