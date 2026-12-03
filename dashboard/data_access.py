"""Dashboard data access: thin wrappers around database.queries returning pandas DataFrames.

Kept free of Streamlit so it can be unit-tested with mongomock.
"""
from __future__ import annotations

import pandas as pd
from pymongo.database import Database

from database import queries as q
from database.mongo import AGG_MONTHLY, QUALITY_REPORTS, SERVING_METADATA

MISSING = q.MISSING_LABEL


def _df(rows: list[dict], key_name: str) -> pd.DataFrame:
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    if "_id" in df.columns and df["_id"].apply(lambda v: isinstance(v, dict)).any():
        keys = pd.json_normalize(df["_id"])
        df = pd.concat([keys, df.drop(columns="_id")], axis=1)
    else:
        df = df.rename(columns={"_id": key_name})
        df[key_name] = df[key_name].fillna(MISSING)
    return df


def add_shares(df: pd.DataFrame, col: str = "complaints") -> pd.DataFrame:
    if df.empty:
        return df
    total = df[col].sum()
    df = df.copy()
    df["share_pct"] = (df[col] / total * 100).round(1) if total else 0.0
    return df


def filter_options(db: Database) -> dict:
    coll = db[AGG_MONTHLY]

    def distinct(field):
        values = coll.distinct(field)
        clean = sorted(v for v in values if v is not None)
        return clean + ([MISSING] if None in values else [])

    months = sorted(v for v in coll.distinct("year_month") if v)
    return {"months": months, "sub_products": distinct("sub_product"), "states": distinct("state"),
            "issues": distinct("issue"), "channels": distinct("submitted_via")}


def metadata(db: Database) -> dict:
    return db[SERVING_METADATA].find_one({"_id": "latest"}) or {}


def latest_quality_report(db: Database) -> dict:
    meta = metadata(db)
    if not meta:
        return {}
    return db[QUALITY_REPORTS].find_one({"_id": meta.get("curated_run_id")}) or {}


def trend(db: Database, f: q.Filters, granularity: str = "Month") -> pd.DataFrame:
    df = _df(q.run(db, q.monthly_trend_pipeline(f)), "year_month")
    if df.empty:
        return df
    df["period"] = df["year_month"]
    if granularity != "Month":
        dt = pd.to_datetime(df["year_month"] + "-01")
        df["period"] = dt.dt.year.astype(str) if granularity == "Year" else \
            dt.dt.year.astype(str) + "-Q" + dt.dt.quarter.astype(str)
        df["months_in_period"] = 1
        num = ["complaints", "timely_yes", "timely_no", "timely_missing_or_invalid", "interval_days_sum",
               "interval_valid_n", "interval_negative_n", "interval_missing_n", "months_in_period"]
        df = df.groupby("period", as_index=False)[num].sum()
    df["timely_pct"] = (df["timely_yes"] / (df["timely_yes"] + df["timely_no"]).where(lambda s: s > 0) * 100).round(1)
    df["avg_interval_days"] = (df["interval_days_sum"] / df["interval_valid_n"].where(lambda s: s > 0)).round(1)
    df["change_pct"] = (df["complaints"].pct_change() * 100).round(1)
    return df


def mark_partial(df: pd.DataFrame, latest_date: str | None, granularity: str) -> pd.DataFrame:
    """Label the period containing the latest record date as partial."""
    if df.empty or not latest_date:
        return df
    latest = pd.Timestamp(latest_date)
    period_of_latest = {"Month": latest.strftime("%Y-%m"), "Quarter": f"{latest.year}-Q{latest.quarter}",
                        "Year": str(latest.year)}[granularity]
    df = df.copy()
    df["partial"] = df["period"] == period_of_latest
    if granularity == "Quarter" and "months_in_period" in df.columns:
        df.loc[df["months_in_period"] < 3, "partial"] = True
    return df


def grouped(db: Database, pipeline: list[dict], key: str, collection: str = AGG_MONTHLY) -> pd.DataFrame:
    return add_shares(_df(q.run(db, pipeline, collection), key))


def issues(db, f, by_group=False):
    return grouped(db, q.issue_pipeline(f, by_group), "issue_group" if by_group else "issue")


def sub_issues(db, f):
    return add_shares(_df(q.run_on_complaints(db, q.sub_issue_pipeline(f)), "sub_issue"))


def states(db, f):
    return grouped(db, q.state_pipeline(f), "state")


def channels(db, f):
    return grouped(db, q.channel_pipeline(f), "submitted_via")


def responses(db, f):
    return grouped(db, q.response_pipeline(f), "company_response")


def sub_products(db, f):
    return grouped(db, q.sub_product_pipeline(f), "sub_product_group")


def sub_product_responses(db, f):
    df = _df(q.run(db, q.sub_product_response_pipeline(f)), "key")
    if df.empty:
        return df
    df["share_within_group_pct"] = (df["complaints"] / df.groupby("sub_product_group")["complaints"].transform("sum")
                                    * 100).round(1)
    return df


def companies(db, f, total: int, limit=15):
    """Top companies; share is of ALL complaints in the selection, not of the top-N."""
    df = _df(q.run_on_complaints(db, q.company_pipeline(f, limit)), "company")
    if not df.empty:
        df["share_pct"] = (df["complaints"] / total * 100).round(1) if total else 0.0
    return df
