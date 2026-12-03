"""Index definitions, designed around the dashboard's actual filters.

Dashboard filters: date range (always), sub-product, state, issue, channel; the
company view filters by company. Every compound index starts with the equality
field and ends with the range field (date_received / year_month), following the
MongoDB equality-sort-range guideline.
"""
from __future__ import annotations

from pymongo import ASCENDING, IndexModel
from pymongo.database import Database

from database.mongo import AGG_MONTHLY, COMPLAINTS, PIPELINE_RUNS

COMPLAINT_INDEXES = [
    IndexModel([("complaint_id", ASCENDING)], unique=True, name="uniq_complaint_id"),
    IndexModel([("date_received", ASCENDING)], name="date_received"),
    IndexModel([("sub_product", ASCENDING), ("date_received", ASCENDING)], name="sub_product_date"),
    IndexModel([("state", ASCENDING), ("date_received", ASCENDING)], name="state_date"),
    IndexModel([("issue", ASCENDING), ("date_received", ASCENDING)], name="issue_date"),
    IndexModel([("company", ASCENDING), ("date_received", ASCENDING)], name="company_date"),
]

AGG_INDEXES = [
    IndexModel([("year_month", ASCENDING)], name="year_month"),
    IndexModel([("sub_product", ASCENDING), ("year_month", ASCENDING)], name="sub_product_month"),
    IndexModel([("state", ASCENDING), ("year_month", ASCENDING)], name="state_month"),
    IndexModel([("issue", ASCENDING), ("year_month", ASCENDING)], name="issue_month"),
]

RUN_INDEXES = [IndexModel([("kind", ASCENDING), ("finished_at", ASCENDING)], name="kind_finished")]


def create_indexes(db: Database, include_secondary: bool = True) -> None:
    complaint_indexes = COMPLAINT_INDEXES if include_secondary else COMPLAINT_INDEXES[:1]
    db[COMPLAINTS].create_indexes(complaint_indexes)
    if include_secondary:
        db[AGG_MONTHLY].create_indexes(AGG_INDEXES)
    db[PIPELINE_RUNS].create_indexes(RUN_INDEXES)


def drop_secondary_indexes(db: Database) -> None:
    """Used by the benchmark: keep _id and the unique business key only."""
    for coll in (COMPLAINTS, AGG_MONTHLY):
        for name in list(db[coll].index_information()):
            if name not in ("_id_", "uniq_complaint_id"):
                db[coll].drop_index(name)
