"""Pure Spark transformations: raw canonical records -> curated records.

Every function takes and returns DataFrames so it can be unit-tested with
small in-memory inputs (tests/test_spark_transform.py).
"""
from __future__ import annotations

from datetime import date
from itertools import chain

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from processing.schema import CANONICAL_RAW, LINEAGE_COLUMNS, US_STATES_AND_TERRITORIES

MISSING_TOKENS = ["", "N/A", "NA", "n/a", "None", "none", "null", "NULL", "-"]
SOURCE_PRIORITY = {"api": 2, "full_load": 1}
CATEGORICAL = ["product", "sub_product", "issue", "sub_issue", "company", "submitted_via",
               "company_response", "company_public_response", "tags", "consumer_disputed",
               "consumer_consent_provided"]


def standardise(df: DataFrame) -> DataFrame:
    """Trim strings, collapse internal whitespace and turn missing tokens into nulls."""
    for c in CANONICAL_RAW:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
        col = F.regexp_replace(F.trim(F.col(c).cast("string")), r"\s+", " ")
        df = df.withColumn(c, F.when(col.isin(MISSING_TOKENS), None).otherwise(col))
    return (
        df.withColumn("state", F.upper("state"))
          .withColumn("timely_raw", F.initcap(F.lower("timely_raw")))
          .withColumn("zip_code", F.upper("zip_code"))
    )


def parse_date(col: str):
    """Accepts YYYY-MM-DD, ISO timestamps (API) and the older MM/DD/YYYY or MM/DD/YY formats."""
    raw = F.col(col)
    return F.coalesce(
        F.to_date(F.substring(raw, 1, 10), "yyyy-MM-dd"),
        F.to_date(raw, "MM/dd/yyyy"),
        F.to_date(raw, "M/d/yyyy"),
        F.to_date(raw, "MM/dd/yy"),
    )


def apply_scope(df: DataFrame, products: list[str], sub_products: list[str] | None = None,
                issues: list[str] | None = None) -> tuple[DataFrame, DataFrame]:
    cond = F.col("product").isin(products)
    if sub_products:
        cond = cond & F.col("sub_product").isin(sub_products)
    if issues:
        cond = cond & F.col("issue").isin(issues)
    cond = F.coalesce(cond, F.lit(False))
    return df.filter(cond), df.filter(~cond)


def validate(df: DataFrame, run_date: date) -> tuple[DataFrame, DataFrame]:
    """Parse ids/dates and split into valid and rejected (with reasons)."""
    df = (
        df.withColumn("complaint_id",
                      F.when(F.col("complaint_id_raw").rlike(r"^\d+$"), F.col("complaint_id_raw").cast("long")))
          .withColumn("date_received", parse_date("date_received_raw"))
          .withColumn("date_sent_to_company", parse_date("date_sent_to_company_raw"))
    )
    reasons = F.array_compact(F.array(
        F.when(F.col("complaint_id_raw").isNull(), F.lit("missing_complaint_id")),
        F.when(F.col("complaint_id_raw").isNotNull() & F.col("complaint_id").isNull(), F.lit("invalid_complaint_id")),
        F.when(F.col("date_received_raw").isNull(), F.lit("missing_date_received")),
        F.when(F.col("date_received_raw").isNotNull() & F.col("date_received").isNull(), F.lit("invalid_date_received")),
        F.when(F.col("date_received") > F.lit(run_date), F.lit("future_date_received")),
    ))
    df = df.withColumn("reject_reasons", reasons)
    rejected = df.filter(F.size("reject_reasons") > 0).withColumn(
        "reject_reason", F.concat_ws(";", "reject_reasons"))
    valid = df.filter(F.size("reject_reasons") == 0).drop("reject_reasons")
    return valid, rejected


def deduplicate(df: DataFrame) -> tuple[DataFrame, dict]:
    """Keep one record per complaint_id.

    Rule: the most recently ingested version wins (ingested_at desc); ties go to
    the API over the full load, then to the latest raw path, then record_hash
    (a deterministic final tie-break so reruns always keep the same version). CFPB updates
    records after publication (e.g. company response), so the newest snapshot
    reflects the current published state.
    """
    priority = F.create_map(*chain.from_iterable((F.lit(k), F.lit(v)) for k, v in SOURCE_PRIORITY.items()))
    business = ["date_received_raw", "product", "sub_product", "issue", "sub_issue", "company", "state",
                "zip_code", "submitted_via", "date_sent_to_company_raw", "company_response", "timely_raw",
                "tags", "company_public_response"]
    df = df.withColumn("record_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("<null>"))
                                                                for c in business]), 256))
    w = Window.partitionBy("complaint_id").orderBy(
        F.col("ingested_at").desc(), priority[F.col("data_source")].desc(), F.col("raw_path").desc(),
        F.col("record_hash").desc())
    ranked = df.withColumn("_rank", F.row_number().over(w)) \
               .withColumn("_versions", F.count(F.lit(1)).over(Window.partitionBy("complaint_id"))) \
               .withColumn("_distinct_hashes", F.size(F.collect_set("record_hash").over(Window.partitionBy("complaint_id"))))
    stats_row = ranked.agg(
        F.count(F.lit(1)).alias("records_before"),
        F.countDistinct("complaint_id").alias("distinct_ids"),
        F.sum(F.when((F.col("_rank") == 1) & (F.col("_versions") > 1), 1).otherwise(0)).alias("ids_with_duplicates"),
        F.sum(F.when((F.col("_rank") == 1) & (F.col("_distinct_hashes") > 1), 1).otherwise(0)).alias("ids_with_conflicting_values"),
    ).collect()[0].asDict()
    stats = {k: int(v or 0) for k, v in stats_row.items()}
    stats["duplicates_removed"] = stats["records_before"] - stats["distinct_ids"]
    deduped = ranked.filter(F.col("_rank") == 1).drop("_rank", "_versions", "_distinct_hashes")
    return deduped, stats


def _mapping_expr(col: str, mapping: dict):
    if not mapping:
        return F.col(col)
    m = F.create_map(*chain.from_iterable((F.lit(k), F.lit(v)) for k, v in mapping.items()))
    return F.coalesce(m[F.col(col)], F.col(col))


def enrich(df: DataFrame, option_cfg: dict, curated_run_id: str) -> DataFrame:
    """Derived fields, analytical groups and quality flags."""
    states = list(US_STATES_AND_TERRITORIES)
    interval = F.datediff("date_sent_to_company", "date_received")
    issues_with_sub = df.filter(F.col("sub_issue").isNotNull()).select("issue").distinct() \
                        .withColumn("_issue_has_sub", F.lit(True))
    df = df.join(F.broadcast(issues_with_sub), on="issue", how="left")
    return (
        df.withColumn("year", F.year("date_received"))
          .withColumn("month", F.month("date_received"))
          .withColumn("year_month", F.date_format("date_received", "yyyy-MM"))
          .withColumn("quarter", F.concat(F.year("date_received").cast("string"), F.lit("-Q"),
                                          F.quarter("date_received").cast("string")))
          .withColumn("receipt_to_referral_days",
                      F.when(F.col("date_sent_to_company").isNotNull(), interval).cast("int"))
          .withColumn("interval_status",
                      F.when(F.col("date_sent_to_company_raw").isNull(), "missing")
                       .when(F.col("date_sent_to_company").isNull(), "invalid_date")
                       .when(interval < 0, "negative")
                       .otherwise("valid"))
          .withColumn("state_status",
                      F.when(F.col("state").isNull(), "missing")
                       .when(F.col("state").isin(states), "valid")
                       .otherwise("invalid"))
          .withColumn("timely",
                      F.when(F.col("timely_raw").isin("Yes", "No"), F.col("timely_raw")))
          .withColumn("timely_status",
                      F.when(F.col("timely_raw").isNull(), "missing")
                       .when(F.col("timely_raw").isin("Yes", "No"), "valid")
                       .otherwise("invalid"))
          .withColumn("sub_issue_status",
                      F.when(F.col("sub_issue").isNotNull(), "present")
                       .when(F.col("_issue_has_sub").isNull(), "not_applicable")
                       .otherwise("missing"))
          .withColumn("sub_product_group", _mapping_expr("sub_product", option_cfg.get("sub_product_groups", {})))
          .withColumn("issue_group", _mapping_expr("issue", option_cfg.get("issue_groups", {})))
          .withColumn("option_number", F.lit(int(option_cfg["option_number"])))
          .withColumn("curated_run_id", F.lit(curated_run_id))
          .drop("_issue_has_sub")
    )


CURATED_COLUMNS = [
    "complaint_id", "date_received", "date_sent_to_company", "year", "month", "year_month", "quarter",
    "product", "sub_product", "sub_product_group", "issue", "issue_group", "sub_issue", "sub_issue_status",
    "company", "state", "state_status", "zip_code", "submitted_via", "company_response",
    "company_public_response", "timely", "timely_status", "receipt_to_referral_days", "interval_status",
    "tags", "consumer_disputed", "option_number", "record_hash", "curated_run_id",
] + LINEAGE_COLUMNS


def select_curated(df: DataFrame) -> DataFrame:
    return df.select(*CURATED_COLUMNS)


AGG_KEYS = ["year_month", "year", "sub_product", "sub_product_group", "issue", "issue_group",
            "state", "submitted_via", "company_response"]


def monthly_aggregates(curated: DataFrame) -> DataFrame:
    """Dashboard-ready aggregate: one row per month x filter combination."""
    valid_interval = F.col("interval_status") == "valid"
    return (
        curated.groupBy(*AGG_KEYS)
        .agg(
            F.countDistinct("complaint_id").alias("complaints"),
            F.sum(F.when(F.col("timely") == "Yes", 1).otherwise(0)).alias("timely_yes"),
            F.sum(F.when(F.col("timely") == "No", 1).otherwise(0)).alias("timely_no"),
            F.sum(F.when(F.col("timely").isNull(), 1).otherwise(0)).alias("timely_missing_or_invalid"),
            F.sum(F.when(valid_interval, F.col("receipt_to_referral_days")).otherwise(0)).alias("interval_days_sum"),
            F.sum(F.when(valid_interval, 1).otherwise(0)).alias("interval_valid_n"),
            F.sum(F.when(F.col("interval_status") == "negative", 1).otherwise(0)).alias("interval_negative_n"),
            F.sum(F.when(F.col("interval_status").isin("missing", "invalid_date"), 1).otherwise(0)).alias("interval_missing_n"),
        )
    )
