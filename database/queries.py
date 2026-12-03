"""Aggregation queries used by the dashboard, the analysis and the index benchmark.

All functions take a `Filters` object so the dashboard, notebook-style analysis
and tests share exactly the same metric definitions.

Metric definitions
  * complaints        : count of distinct curated Complaint IDs
  * timely %          : timely_yes / (timely_yes + timely_no); missing/invalid reported separately
  * receipt-to-referral days: mean of (date_sent_to_company - date_received) over valid,
                        non-negative intervals; negative and missing intervals reported separately
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone

from pymongo.database import Database

from database.mongo import AGG_MONTHLY, COMPLAINTS

MISSING_LABEL = "(missing)"


@dataclass
class Filters:
    start_month: str | None = None  # "YYYY-MM" inclusive
    end_month: str | None = None    # "YYYY-MM" inclusive
    sub_products: list[str] = field(default_factory=list)
    states: list[str] = field(default_factory=list)
    issues: list[str] = field(default_factory=list)
    channels: list[str] = field(default_factory=list)
    companies: list[str] = field(default_factory=list)

    def validate(self) -> None:
        for m in (self.start_month, self.end_month):
            if m is not None:
                datetime.strptime(m, "%Y-%m")
        if self.start_month and self.end_month and self.start_month > self.end_month:
            raise ValueError("Start month is after end month")


def _in(values: list[str]) -> dict:
    return {"$in": [None if v == MISSING_LABEL else v for v in values]}


def _month_start(ym: str) -> datetime:
    return datetime.strptime(ym, "%Y-%m").replace(tzinfo=timezone.utc)


def _next_month(ym: str) -> datetime:
    d = _month_start(ym)
    return d.replace(year=d.year + 1, month=1) if d.month == 12 else d.replace(month=d.month + 1)


def agg_match(f: Filters) -> dict:
    f.validate()
    m: dict = {}
    if f.start_month or f.end_month:
        m["year_month"] = {}
        if f.start_month:
            m["year_month"]["$gte"] = f.start_month
        if f.end_month:
            m["year_month"]["$lte"] = f.end_month
    for key, values in (("sub_product", f.sub_products), ("state", f.states), ("issue", f.issues),
                        ("submitted_via", f.channels)):
        if values:
            m[key] = _in(values)
    return m


def complaint_match(f: Filters) -> dict:
    f.validate()
    m: dict = {}
    if f.start_month or f.end_month:
        m["date_received"] = {}
        if f.start_month:
            m["date_received"]["$gte"] = _month_start(f.start_month)
        if f.end_month:
            m["date_received"]["$lt"] = _next_month(f.end_month)
    for key, values in (("sub_product", f.sub_products), ("state", f.states), ("issue", f.issues),
                        ("submitted_via", f.channels), ("company", f.companies)):
        if values:
            m[key] = _in(values)
    return m


SUM_MEASURES = {
    "complaints": {"$sum": "$complaints"},
    "timely_yes": {"$sum": "$timely_yes"},
    "timely_no": {"$sum": "$timely_no"},
    "timely_missing_or_invalid": {"$sum": "$timely_missing_or_invalid"},
    "interval_days_sum": {"$sum": "$interval_days_sum"},
    "interval_valid_n": {"$sum": "$interval_valid_n"},
    "interval_negative_n": {"$sum": "$interval_negative_n"},
    "interval_missing_n": {"$sum": "$interval_missing_n"},
}

DERIVED = {
    "timely_pct": {"$cond": [{"$gt": [{"$add": ["$timely_yes", "$timely_no"]}, 0]},
                             {"$multiply": [100, {"$divide": ["$timely_yes", {"$add": ["$timely_yes", "$timely_no"]}]}]},
                             None]},
    "avg_interval_days": {"$cond": [{"$gt": ["$interval_valid_n", 0]},
                                    {"$divide": ["$interval_days_sum", "$interval_valid_n"]}, None]},
}


def _grouped(f: Filters, key, sort: dict | None = None, limit: int | None = None) -> list[dict]:
    pipeline = [
        {"$match": agg_match(f)},
        {"$group": {"_id": key, **SUM_MEASURES}},
        {"$addFields": DERIVED},
        {"$sort": sort or {"complaints": -1}},
    ]
    if limit:
        pipeline.append({"$limit": limit})
    return pipeline


# ---------------------------------------------------------------- 1. trends
def monthly_trend_pipeline(f: Filters) -> list[dict]:
    return _grouped(f, "$year_month", sort={"_id": 1})


def yearly_trend_pipeline(f: Filters) -> list[dict]:
    return _grouped(f, "$year", sort={"_id": 1})


# ---------------------------------------------------------------- 2. issues
def issue_pipeline(f: Filters, by_group: bool = False) -> list[dict]:
    return _grouped(f, "$issue_group" if by_group else "$issue")


def sub_issue_pipeline(f: Filters, limit: int = 30) -> list[dict]:
    """Uses the complaint collection (sub-issue is not an aggregate key)."""
    return [
        {"$match": complaint_match(f)},
        {"$group": {"_id": {"issue": "$issue", "sub_issue": {"$ifNull": ["$sub_issue", "(no sub-issue)"]}},
                    "complaints": {"$sum": 1}}},
        {"$sort": {"complaints": -1}},
        {"$limit": limit},
    ]


# ---------------------------------------------------------------- 3. geography / channel
def state_pipeline(f: Filters) -> list[dict]:
    return _grouped(f, "$state")


def channel_pipeline(f: Filters) -> list[dict]:
    return _grouped(f, "$submitted_via")


# ---------------------------------------------------------------- 4. responses
def response_pipeline(f: Filters) -> list[dict]:
    return _grouped(f, "$company_response")


def sub_product_pipeline(f: Filters, by_group: bool = True) -> list[dict]:
    return _grouped(f, "$sub_product_group" if by_group else "$sub_product")


def sub_product_response_pipeline(f: Filters) -> list[dict]:
    return _grouped(f, {"sub_product_group": "$sub_product_group", "company_response": "$company_response"},
                    sort={"_id.sub_product_group": 1, "complaints": -1})


# ---------------------------------------------------------------- 5. companies (complaint collection)
def company_pipeline(f: Filters, limit: int = 15) -> list[dict]:
    return [
        {"$match": complaint_match(f)},
        {"$group": {
            "_id": "$company",
            "complaints": {"$sum": 1},
            "timely_yes": {"$sum": {"$cond": [{"$eq": ["$timely", "Yes"]}, 1, 0]}},
            "timely_no": {"$sum": {"$cond": [{"$eq": ["$timely", "No"]}, 1, 0]}},
            "monetary_relief": {"$sum": {"$cond": [{"$eq": ["$company_response", "Closed with monetary relief"]}, 1, 0]}},
        }},
        {"$addFields": {"timely_pct": DERIVED["timely_pct"],
                        "monetary_relief_pct": {"$multiply": [100, {"$divide": ["$monetary_relief", "$complaints"]}]}}},
        {"$sort": {"complaints": -1}},
        {"$limit": limit},
    ]


# ---------------------------------------------------------------- 6. interval
def interval_by_year_pipeline(f: Filters) -> list[dict]:
    return yearly_trend_pipeline(f)


def state_monthly_counts_pipeline(f: Filters) -> list[dict]:
    """Benchmark query on the complaint collection: monthly counts for selected states/date range."""
    return [
        {"$match": complaint_match(f)},
        {"$group": {"_id": {"state": "$state", "year_month": "$year_month"}, "complaints": {"$sum": 1}}},
        {"$sort": {"_id.year_month": 1}},
    ]


def run(db: Database, pipeline: list[dict], collection: str = AGG_MONTHLY) -> list[dict]:
    return list(db[collection].aggregate(pipeline, allowDiskUse=True))


def run_on_complaints(db: Database, pipeline: list[dict]) -> list[dict]:
    return run(db, pipeline, COMPLAINTS)


# Named list of the "five meaningful aggregation queries" (docs/mongodb.md)
EXAMPLE_QUERIES = {
    "Q1 monthly complaint trend with timely %": (AGG_MONTHLY, monthly_trend_pipeline),
    "Q2 issue mix (sub-issues on complaints)": (COMPLAINTS, sub_issue_pipeline),
    "Q3 complaints by state": (AGG_MONTHLY, state_pipeline),
    "Q4 company response categories + timely %": (AGG_MONTHLY, response_pipeline),
    "Q5 sub-product group comparison": (AGG_MONTHLY, sub_product_pipeline),
    "Q6 top companies with timely % and monetary relief %": (COMPLAINTS, company_pipeline),
    "Q7 receipt-to-referral interval by year": (AGG_MONTHLY, interval_by_year_pipeline),
}
