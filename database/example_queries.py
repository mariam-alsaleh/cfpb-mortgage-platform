"""Run the example aggregation queries and print/save their results.

Usage:  python -m database.example_queries --start 2024-01 --end 2025-12
Writes docs/example_query_results.json (pipelines + first rows) for the report.
"""
from __future__ import annotations

import argparse
import json

from config.settings import REPO_ROOT
from database import queries as q
from database.mongo import get_db


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start")
    parser.add_argument("--end")
    args = parser.parse_args()
    db = get_db()
    f = q.Filters(start_month=args.start, end_month=args.end)
    out = {}
    for name, (coll, builder) in q.EXAMPLE_QUERIES.items():
        pipeline = builder(f)
        rows = q.run(db, pipeline, coll)
        out[name] = {"collection": coll, "pipeline": pipeline, "rows": rows[:10]}
        print(f"\n== {name} ({coll}) ==")
        for r in rows[:5]:
            print("  ", json.dumps(r, default=str))
    (REPO_ROOT / "docs" / "example_query_results.json").write_text(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
