"""Compare representative dashboard queries before and after indexing.

Same data, same query conditions; only the secondary indexes change. For each
query we record MongoDB's explain('executionStats') (winning plan stage, keys
and documents examined, executionTimeMillis) and the median wall-clock time
over several runs.

Output: docs/index_benchmark.json and docs/index_benchmark.md

Usage:  python -m database.benchmark_indexes --repeat 7
Requires a real MongoDB server (explain is not available in mongomock).
"""
from __future__ import annotations

import argparse
import json
import statistics
import time
from pathlib import Path

from pymongo.database import Database

from config.settings import REPO_ROOT
from database import queries as q
from database.indexes import create_indexes, drop_secondary_indexes
from database.mongo import AGG_MONTHLY, COMPLAINTS, get_db


def _latest_year(db: Database) -> int:
    doc = db[COMPLAINTS].find_one(sort=[("date_received", -1)], projection={"year": 1})
    return int(doc["year"]) if doc else 2025


def benchmark_cases(db: Database) -> list[dict]:
    y = _latest_year(db)
    top_company = next(iter(db[COMPLAINTS].aggregate(
        [{"$group": {"_id": "$company", "n": {"$sum": 1}}}, {"$sort": {"n": -1}}, {"$limit": 1}])), {"_id": None})["_id"]
    return [
        {"name": "State + 12-month range, monthly counts (complaints)", "collection": COMPLAINTS,
         "pipeline": q.state_monthly_counts_pipeline(q.Filters(start_month=f"{y}-01", end_month=f"{y}-12", states=["CA"]))},
        {"name": "Company + date range, response mix (complaints)", "collection": COMPLAINTS,
         "pipeline": q.company_pipeline(q.Filters(start_month=f"{y - 2}-01", end_month=f"{y}-12", companies=[top_company]))},
        {"name": "Issue + 3-year range, sub-issue breakdown (complaints)", "collection": COMPLAINTS,
         "pipeline": q.sub_issue_pipeline(q.Filters(start_month=f"{y - 2}-01", end_month=f"{y}-12",
                                                    issues=["Struggling to pay mortgage"]))},
        {"name": "Date range only, monthly trend (agg_monthly)", "collection": AGG_MONTHLY,
         "pipeline": q.monthly_trend_pipeline(q.Filters(start_month=f"{y}-01", end_month=f"{y}-12"))},
        {"name": "State filter, response mix (agg_monthly)", "collection": AGG_MONTHLY,
         "pipeline": q.response_pipeline(q.Filters(start_month=f"{y - 4}-01", end_month=f"{y}-12", states=["TX"]))},
    ]


def _plan_summary(explain: dict) -> dict:
    """Extract stage and counters from an aggregate explain (handles $cursor and SBE layouts)."""
    stats = explain.get("executionStats")
    plan = None
    if stats is None:
        for stage in explain.get("stages", []):
            if "$cursor" in stage:
                stats = stage["$cursor"].get("executionStats")
                plan = stage["$cursor"].get("queryPlanner", {}).get("winningPlan")
                break
    plan = plan or explain.get("queryPlanner", {}).get("winningPlan", {})
    text = json.dumps(plan)
    stage = "IXSCAN" if "IXSCAN" in text else ("COLLSCAN" if "COLLSCAN" in text else "other")
    index = None
    if "indexName" in text:
        index = text.split('"indexName": "')[1].split('"')[0]
    stats = stats or {}
    return {"stage": stage, "index": index, "keys_examined": stats.get("totalKeysExamined"),
            "docs_examined": stats.get("totalDocsExamined"), "n_returned": stats.get("nReturned"),
            "execution_ms": stats.get("executionTimeMillis")}


def measure(db: Database, case: dict, repeat: int) -> dict:
    coll = db[case["collection"]]
    explain = db.command("explain", {"aggregate": coll.name, "pipeline": case["pipeline"], "cursor": {}},
                         verbosity="executionStats")
    times = []
    for _ in range(repeat):
        t0 = time.perf_counter()
        list(coll.aggregate(case["pipeline"]))
        times.append((time.perf_counter() - t0) * 1000)
    return {**_plan_summary(explain), "median_wall_ms": round(statistics.median(times), 2)}


def run(db: Database, repeat: int = 7) -> dict:
    cases = benchmark_cases(db)
    drop_secondary_indexes(db)
    before = [measure(db, c, repeat) for c in cases]
    create_indexes(db)
    after = [measure(db, c, repeat) for c in cases]
    results = {
        "documents": {"complaints": db[COMPLAINTS].estimated_document_count(),
                      "agg_monthly": db[AGG_MONTHLY].estimated_document_count()},
        "repeat": repeat,
        "cases": [{"name": c["name"], "collection": c["collection"], "pipeline": c["pipeline"],
                   "before": b, "after": a} for c, b, a in zip(cases, before, after)],
    }
    return results


def to_markdown(results: dict) -> str:
    lines = ["# Index benchmark (before vs after)", "",
             f"Documents: complaints={results['documents']['complaints']:,}, "
             f"agg_monthly={results['documents']['agg_monthly']:,}. Median of {results['repeat']} runs.", "",
             "| Query | Before: stage / docs examined / ms | After: stage (index) / docs examined / ms |",
             "|---|---|---|"]
    for c in results["cases"]:
        b, a = c["before"], c["after"]
        lines.append(f"| {c['name']} | {b['stage']} / {b['docs_examined']} / {b['median_wall_ms']} | "
                     f"{a['stage']} ({a['index']}) / {a['docs_examined']} / {a['median_wall_ms']} |")
    lines += ["", "Interpretation: a drop in documents examined shows the index lets MongoDB read only the "
              "matching range instead of scanning the collection; wall-clock gains grow with collection size. "
              "Queries on the small agg_monthly collection may show little difference."]
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--repeat", type=int, default=7)
    args = parser.parse_args()
    results = run(get_db(), args.repeat)
    out = REPO_ROOT / "docs"
    (out / "index_benchmark.json").write_text(json.dumps(results, indent=2, default=str))
    (out / "index_benchmark.md").write_text(to_markdown(results))
    print(to_markdown(results))


if __name__ == "__main__":
    main()
