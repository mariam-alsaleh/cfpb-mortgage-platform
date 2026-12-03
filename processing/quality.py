"""Data quality report: uniqueness, completeness, validity, consistency, freshness, reconciliation."""
from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

COMPLETENESS_FIELDS = ["complaint_id", "date_received", "date_sent_to_company", "product", "sub_product",
                       "issue", "sub_issue", "company", "state", "zip_code", "submitted_via",
                       "company_response", "timely", "tags"]
# fields where a null is expected for many records and is not a quality problem
NOT_APPLICABLE_NOTES = {
    "sub_issue": "Some issues have no sub-issue by CFPB design (sub_issue_status = not_applicable).",
    "tags": "Tags are only present for older-American / servicemember complaints.",
    "sub_product": "Older records may have no sub-product.",
}


class QualityGateError(RuntimeError):
    pass


def _ratio(n: int, d: int) -> float:
    return round(n / d, 6) if d else 0.0


def completeness(curated: DataFrame, total: int) -> dict:
    exprs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in COMPLETENESS_FIELDS]
    row = curated.agg(*exprs).collect()[0].asDict()
    sub_issue_status = {r["sub_issue_status"]: r["count"] for r in
                        curated.groupBy("sub_issue_status").count().collect()}
    out = {}
    for c in COMPLETENESS_FIELDS:
        missing = int(row[c] or 0)
        entry = {"missing": missing, "missing_ratio": _ratio(missing, total),
                 "completeness": round(1 - _ratio(missing, total), 6)}
        if c in NOT_APPLICABLE_NOTES:
            entry["note"] = NOT_APPLICABLE_NOTES[c]
        out[c] = entry
    out["sub_issue"]["not_applicable"] = int(sub_issue_status.get("not_applicable", 0))
    out["sub_issue"]["missing_where_applicable"] = int(sub_issue_status.get("missing", 0))
    return out


def _examples(df: DataFrame, cond, cols: list[str], n: int = 5) -> list[dict]:
    return [r.asDict() for r in df.filter(cond).select(*cols).limit(n).collect()]


def validity(curated: DataFrame, rejected: DataFrame) -> dict:
    counts = {r["interval_status"]: r["count"] for r in curated.groupBy("interval_status").count().collect()}
    states = {r["state_status"]: r["count"] for r in curated.groupBy("state_status").count().collect()}
    timely = {r["timely_status"]: r["count"] for r in curated.groupBy("timely_status").count().collect()}
    reasons = {r["reason"]: r["count"] for r in
               rejected.select(F.explode(F.split("reject_reason", ";")).alias("reason")).groupBy("reason").count().collect()}
    return {
        "rejected_by_reason": reasons,
        "rejected_examples": _examples(rejected, F.lit(True),
                                       ["complaint_id_raw", "date_received_raw", "reject_reason", "raw_path"]),
        "interval_status": counts,
        "negative_interval_examples": _examples(curated, F.col("interval_status") == "negative",
                                                ["complaint_id", "date_received", "date_sent_to_company",
                                                 "receipt_to_referral_days"]),
        "state_status": states,
        "invalid_state_examples": _examples(curated, F.col("state_status") == "invalid", ["complaint_id", "state"]),
        "timely_status": timely,
        "invalid_timely_examples": _examples(curated, F.col("timely_status") == "invalid", ["complaint_id", "timely_raw"])
        if "timely_raw" in curated.columns else [],
    }


def consistency(curated: DataFrame, option_cfg: dict) -> dict:
    sub_products = sorted(r[0] for r in curated.select("sub_product").distinct().collect() if r[0])
    issues = sorted(r[0] for r in curated.select("issue").distinct().collect() if r[0])
    sp_map, is_map = option_cfg.get("sub_product_groups", {}), option_cfg.get("issue_groups", {})
    by_year = curated.groupBy("year").agg(F.countDistinct("issue").alias("distinct_issues"),
                                          F.countDistinct("sub_product").alias("distinct_sub_products")) \
                     .orderBy("year").collect()
    return {
        "distinct_sub_products": sub_products,
        "unmapped_sub_products": [s for s in sub_products if s not in sp_map],
        "distinct_issues": issues,
        "unmapped_issues": [i for i in issues if i not in is_map],
        "issue_sub_issue_combinations": curated.select("issue", "sub_issue").distinct().count(),
        "labels_by_year": [r.asDict() for r in by_year],
    }


def build_report(*, run_id: str, run_date: date, option_cfg: dict, thresholds: dict, curated: DataFrame,
                 rejected: DataFrame, recon: dict, dedup_stats: dict, latest_ingestion: str | None) -> dict:
    total = recon["curated"]
    curated_dupes = total - curated.select("complaint_id").distinct().count()
    null_ids = curated.filter(F.col("complaint_id").isNull()).count()
    null_dates = curated.filter(F.col("date_received").isNull()).count()
    latest = curated.agg(F.max("date_received")).collect()[0][0]
    comp = completeness(curated, total)
    valid = validity(curated, rejected)
    in_scope = recon["in_scope"]

    checks_cfg = thresholds["checks"]
    results = []

    def add(name, passed, value, detail=None):
        cfg = checks_cfg[name]
        results.append({"check": name, "severity": cfg["severity"], "rule": cfg["rule"],
                        "passed": bool(passed), "value": value, **({"detail": detail} if detail else {})})

    add("curated_complaint_id_unique", curated_dupes == 0, curated_dupes)
    add("curated_complaint_id_present", null_ids == 0, null_ids)
    add("curated_date_received_valid", null_dates == 0, null_dates)
    add("reconciliation_balanced", recon["balanced"], recon["difference"])
    add("rejected_rate_max", _ratio(recon["rejected"], in_scope) <= checks_cfg["rejected_rate_max"]["max_ratio"],
        _ratio(recon["rejected"], in_scope))
    add("zip_code_missing_max", comp["zip_code"]["missing_ratio"] <= checks_cfg["zip_code_missing_max"]["max_ratio"],
        comp["zip_code"]["missing_ratio"])
    add("state_missing_max", comp["state"]["missing_ratio"] <= checks_cfg["state_missing_max"]["max_ratio"],
        comp["state"]["missing_ratio"])
    invalid_states = valid["state_status"].get("invalid", 0)
    add("state_invalid_max", _ratio(invalid_states, total) <= checks_cfg["state_invalid_max"]["max_ratio"],
        _ratio(invalid_states, total))
    timely_bad = valid["timely_status"].get("missing", 0) + valid["timely_status"].get("invalid", 0)
    add("timely_invalid_max", _ratio(timely_bad, total) <= checks_cfg["timely_invalid_max"]["max_ratio"],
        _ratio(timely_bad, total))
    neg = valid["interval_status"].get("negative", 0)
    add("negative_interval_max", _ratio(neg, total) <= checks_cfg["negative_interval_max"]["max_ratio"],
        _ratio(neg, total))
    lag_days = (run_date - latest).days if latest else None
    add("freshness_max_days", lag_days is not None and lag_days <= checks_cfg["freshness_max_days"]["max_days"],
        lag_days, f"latest date_received {latest}")

    failed = [r["check"] for r in results if not r["passed"] and r["severity"] == "fail"]
    warnings = [r["check"] for r in results if not r["passed"] and r["severity"] == "warn"]
    return {
        "run_id": run_id,
        "run_date": run_date.isoformat(),
        "option": {"number": option_cfg["option_number"], "name": option_cfg["option_name"],
                   "filters": option_cfg["filters"]},
        "status": "failed" if failed else ("passed_with_warnings" if warnings else "passed"),
        "failed_checks": failed,
        "warnings": warnings,
        "checks": results,
        "uniqueness": {**dedup_stats, "curated_duplicate_ids": curated_dupes},
        "completeness": comp,
        "validity": valid,
        "consistency": consistency(curated, option_cfg),
        "freshness": {"latest_date_received": latest.isoformat() if latest else None,
                      "days_behind_run_date": lag_days, "latest_successful_ingestion": latest_ingestion},
        "reconciliation": recon,
    }


def reconcile(*, input_records: int, filtered_out: int, rejected: int, duplicates_removed: int, curated: int) -> dict:
    accounted = filtered_out + rejected + duplicates_removed + curated
    return {
        "input": input_records,
        "filtered_out_of_scope": filtered_out,
        "in_scope": input_records - filtered_out,
        "rejected": rejected,
        "duplicates_removed": duplicates_removed,
        "curated": curated,
        "difference": input_records - accounted,
        "balanced": input_records == accounted,
        "formula": "input = filtered_out_of_scope + rejected + duplicates_removed + curated",
    }
