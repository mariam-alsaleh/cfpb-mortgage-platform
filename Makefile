# Convenience wrappers around docker compose. Run `make help` for the list.
RUN = docker compose run --rm pipeline

.PHONY: help up down reset sample full-load collect demo-collect process load pipeline replay analysis queries benchmark test logs

help:
	@grep -E '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-14s %s\n", $$1, $$2}'

up: ## Build images and start MinIO, MongoDB, scheduler and dashboard
	docker compose up -d --build

down: ## Stop all services (data volumes are kept)
	docker compose down

reset: ## Stop and DELETE all data volumes (MinIO, MongoDB, work dir)
	docker compose down -v

sample: ## Dev: load the synthetic sample as the full load, then process and serve it
	$(RUN) python -m ingestion.run_pipeline --steps full,process,load --full-load-file tests/fixtures/sample_complaints.csv

full-load: ## Download the official full CSV ZIP into the raw layer (large: several GB)
	$(RUN) python -m ingestion.historical_load

collect: ## Incremental API collection from the high-water mark
	$(RUN) python -m ingestion.api_collector

demo-collect: ## Bounded demo window, e.g. make demo-collect START=2026-11-20 END=2026-11-22
	$(RUN) python -m ingestion.api_collector --start $(START) --end $(END)

process: ## Spark: raw -> curated, aggregates, quality report
	$(RUN) python -m processing.spark_job

load: ## Load curated output into MongoDB
	$(RUN) python -m database.load_mongo

pipeline: ## collect + process + load (what the scheduler runs)
	$(RUN) python -m ingestion.run_pipeline

replay: ## Re-process and re-load without collecting: counts must not change
	$(RUN) python -m ingestion.run_pipeline --steps process,load

analysis: ## Reproducible analysis -> analytics/outputs/
	$(RUN) python -m analytics.analysis

queries: ## Run the example aggregation queries -> docs/example_query_results.json
	$(RUN) python -m database.example_queries

benchmark: ## Index before/after comparison -> docs/index_benchmark.md
	$(RUN) python -m database.benchmark_indexes

test: ## Run the test suite inside the container
	$(RUN) pytest -q

logs: ## Follow scheduler and dashboard logs
	docker compose logs -f scheduler dashboard
