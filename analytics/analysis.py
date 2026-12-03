"""Reproducible analysis for Option 3 - Mortgages.

Answers the five analytical questions from the MongoDB serving layer using the
same query definitions as the dashboard (database/queries.py), and saves every
result to analytics/outputs/ plus a generated summary (findings.md). Numbers in
the report must come from these outputs.

Analytical questions (Q2 and Q4 are the two pre-declared demo questions):
  Q1 How has the volume of published mortgage complaints changed year by year,
     and which years show the largest shifts?
  Q2 What is the mix of mortgage issues, and how has the share of complaints about
     struggling to pay / loss mitigation changed over time (across the 2017 label change)?
  Q3 Which states account for the largest shares of mortgage complaints, and how much
     of the data has no state?
  Q4 How do company response categories and the timely-response percentage differ
     across mortgage sub-product groups (raw counts and within-group percentages)?
  Q5 How has the receipt-to-referral interval changed over time, and how many
     records have negative or missing intervals?

Usage:  python -m analytics.analysis [--start 2015-01] [--end 2025-12]
"""
from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

from dashboard import data_access as da
from database import queries as q
from database.mongo import get_db

OUT = Path(__file__).parent / "outputs"


def complete_years_only(df: pd.DataFrame, latest_date: str | None) -> pd.DataFrame:
    df = df.copy()
    df["partial_year"] = False
    if latest_date:
        latest = pd.Timestamp(latest_date)
        if not (latest.month == 12 and latest.day == 31):
            df.loc[df["period"] == str(latest.year), "partial_year"] = True
    return df


def q1_yearly(db, f, meta):
    df = da.trend(db, f, "Year")
    df = complete_years_only(df, meta.get("latest_date_received"))
    return df[["period", "complaints", "change_pct", "partial_year"]]


def q2_issue_share_over_time(db, f):
    rows = q.run(db, q._grouped(f, {"year": "$year", "issue_group": "$issue_group"}, sort={"_id.year": 1}))
    df = pd.json_normalize(rows)
    if df.empty:
        return df
    df = df.rename(columns={"_id.year": "year", "_id.issue_group": "issue_group"})
    df["share_within_year_pct"] = (df["complaints"] / df.groupby("year")["complaints"].transform("sum") * 100).round(1)
    return df[["year", "issue_group", "complaints", "share_within_year_pct"]].sort_values(["year", "complaints"],
                                                                                         ascending=[True, False])


def q5_interval(db, f):
    df = da.trend(db, f, "Year")
    return df[["period", "complaints", "avg_interval_days", "interval_valid_n", "interval_negative_n",
               "interval_missing_n"]]


def write_findings(results: dict, meta: dict, f: q.Filters) -> str:
    y = results["q1_yearly"]
    full = y[~y["partial_year"]]
    lines = [
        "# Findings summary (generated - Option 3 Mortgages)", "",
        f"Scope: product = Mortgage | period {f.start_month or 'all'} to {f.end_month or 'all'} | "
        f"curated run `{meta.get('curated_run_id')}` | latest complaint date {meta.get('latest_date_received')}.", "",
        "All figures below are generated from analytics/outputs/*.csv. Partial years are excluded from change comparisons.", "",
        "## Q1 Yearly volume",
    ]
    if not full.empty:
        top = full.loc[full["complaints"].idxmax()]
        lines.append(f"- Highest complete year: {top['period']} with {int(top['complaints']):,} complaints.")
        ch = full.dropna(subset=["change_pct"])
        if not ch.empty:
            up, down = ch.loc[ch["change_pct"].idxmax()], ch.loc[ch["change_pct"].idxmin()]
            lines.append(f"- Largest increase: {up['period']} ({up['change_pct']:+.1f}%); "
                         f"largest decrease: {down['period']} ({down['change_pct']:+.1f}%).")
    q2 = results["q2_issue_share_over_time"]
    lines.append("\n## Q2 Issue mix")
    if not q2.empty:
        last = q2[q2["year"] == q2["year"].max()].head(3)
        lines += [f"- {r.issue_group}: {r.share_within_year_pct}% of {int(r.year)} complaints ({int(r.complaints):,})"
                  for r in last.itertuples()]
    st = results["q3_states"]
    lines.append("\n## Q3 States")
    if not st.empty:
        lines += [f"- {r.state}: {r.share_pct}% ({int(r.complaints):,})" for r in st.head(5).itertuples()]
        missing = st.loc[st["state"] == q.MISSING_LABEL, "complaints"].sum()
        lines.append(f"- Records without a state: {int(missing):,}. Shares are not population-adjusted.")
    sp = results["q4_sub_products"]
    lines.append("\n## Q4 Sub-product groups: responses and timeliness")
    if not sp.empty:
        lines += [f"- {r.sub_product_group}: {int(r.complaints):,} complaints, timely {r.timely_pct:.1f}%"
                  for r in sp.itertuples() if pd.notna(r.timely_pct)]
    iv = results["q5_interval"]
    lines.append("\n## Q5 Receipt-to-referral interval")
    if not iv.empty:
        lines += [f"- {r.period}: mean {r.avg_interval_days} days over {int(r.interval_valid_n):,} valid intervals "
                  f"(negative {int(r.interval_negative_n)}, missing {int(r.interval_missing_n)})"
                  for r in iv.tail(5).itertuples()]
    lines += ["", "## Limitations", "- Published complaints only; counts are not rates and do not measure quality.",
              "- Recent months are incomplete due to the CFPB publication delay.",
              "- Issue groups bridge the April 2017 taxonomy change and are an analytical approximation."]
    return "\n".join(lines) + "\n"


def run(start: str | None = None, end: str | None = None) -> dict:
    db = get_db()
    f = q.Filters(start_month=start, end_month=end)
    meta = da.metadata(db)
    results = {
        "q1_yearly": q1_yearly(db, f, meta),
        "q2_issue_share_over_time": q2_issue_share_over_time(db, f),
        "q3_states": da.states(db, f),
        "q4_sub_products": da.sub_products(db, f),
        "q4_sub_product_responses": da.sub_product_responses(db, f),
        "q5_interval": q5_interval(db, f),
    }
    OUT.mkdir(parents=True, exist_ok=True)
    for name, df in results.items():
        df.to_csv(OUT / f"{name}.csv", index=False)
    (OUT / "findings.md").write_text(write_findings(results, meta, f))
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start")
    parser.add_argument("--end")
    args = parser.parse_args()
    run(args.start, args.end)
    print((OUT / "findings.md").read_text())


if __name__ == "__main__":
    main()
