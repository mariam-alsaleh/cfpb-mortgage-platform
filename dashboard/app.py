"""Streamlit dashboard - CFPB Mortgage Complaints (Option 3).

Audience: policy analysts / operations managers. Reads only from the MongoDB
serving layer (agg_monthly for most views, complaints for sub-issue and company
views) and shows aggregate results, never individual complaints.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import plotly.express as px  # noqa: E402
import streamlit as st  # noqa: E402
from pymongo.errors import PyMongoError  # noqa: E402

from config.settings import get_settings  # noqa: E402
from dashboard import data_access as da  # noqa: E402
from database.mongo import get_client  # noqa: E402
from database.queries import Filters  # noqa: E402

# Okabe-Ito colour-blind-safe palette
PALETTE = ["#0072B2", "#E69F00", "#009E73", "#CC79A7", "#56B4E9", "#D55E00", "#F0E442", "#000000"]
PRIMARY = PALETTE[0]

LIMITATIONS = """
**What these data can and cannot tell you**
- These are *published* CFPB complaints, not all mortgage customers or problems. Counts reflect how often
  consumers complained, not service quality, fraud or harm.
- Companies with more complaints may simply service more loans; complaint counts are **not** a company ranking.
- CFPB publishes a complaint after the company responds or after 15 days, so the **most recent weeks are incomplete**
  (marked as partial).
- *Timely response* is the company's reported timeliness (valid Yes / (Yes + No)); it does not measure satisfaction.
- *Receipt-to-referral days* is the time from CFPB receipt to referral to the company, **not** the company's resolution time.
- CFPB changed mortgage issue and sub-product labels in April 2017; *issue groups* are the team's mapping across the
  two taxonomies. Original labels are preserved.
- State shares are not adjusted for population or number of mortgages.
"""

st.set_page_config(page_title="Mortgage Complaints - CFPB", layout="wide")


@st.cache_resource(show_spinner=False)
def _db():
    settings = get_settings()
    client = get_client(settings)
    client.admin.command("ping")
    return client[settings.mongo_db]


def connect():
    try:
        return _db()
    except PyMongoError as exc:
        st.error("The database is currently unavailable, so no figures can be shown. "
                 "Start the platform (`docker compose up -d`) and refresh this page.")
        st.caption(f"Technical detail: {type(exc).__name__}")
        st.stop()


def bar(df, x, y, title, horizontal=True, text="share_pct", color=None):
    fig = px.bar(df, x=y if horizontal else x, y=x if horizontal else y, orientation="h" if horizontal else "v",
                 text=df[text].map(lambda v: f"{v:.1f}%") if text in df.columns else None, title=title,
                 color=color, color_discrete_sequence=PALETTE if color else [PRIMARY])
    if horizontal:
        fig.update_layout(yaxis={"categoryorder": "total ascending"})
    fig.update_layout(margin={"l": 10, "r": 10, "t": 50, "b": 10}, height=max(350, 28 * len(df) + 100))
    return fig


def empty_notice():
    st.info("No complaints match the current filters. Widen the date range or clear some filters.")


db = connect()
try:
    meta = da.metadata(db)
    options = da.filter_options(db)
except PyMongoError:
    st.error("The database stopped responding. Refresh the page once it is available again.")
    st.stop()

if not options["months"]:
    st.warning("The serving layer is empty. Run the pipeline first: "
               "`docker compose run --rm pipeline python -m ingestion.run_pipeline`.")
    st.stop()

# ------------------------------------------------------------------ sidebar filters
st.sidebar.header("Filters")
months = options["months"]
default_start = months[max(0, len(months) - 60)]
start = st.sidebar.selectbox("From month", months, index=months.index(default_start))
end = st.sidebar.selectbox("To month", months, index=len(months) - 1)
granularity = st.sidebar.radio("Trend granularity", ["Month", "Quarter", "Year"], index=1, horizontal=True,
                               help="Use quarters or years where monthly counts are sparse.")
f = Filters(
    start_month=start, end_month=end,
    sub_products=st.sidebar.multiselect("Sub-product", options["sub_products"]),
    states=st.sidebar.multiselect("State", options["states"]),
    issues=st.sidebar.multiselect("Issue", options["issues"]),
    channels=st.sidebar.multiselect("Submission channel", options["channels"]),
)
st.sidebar.caption("Empty filter = all values. '(missing)' selects records where the field is blank.")

try:
    f.validate()
except ValueError as exc:
    st.error(f"Invalid date range: {exc}. Choose a 'From' month on or before the 'To' month.")
    st.stop()

# ------------------------------------------------------------------ header + freshness
st.title("Mortgage complaints to the CFPB")
st.caption(f"Option 3 - Mortgages | Product = 'Mortgage' | Period: {start} to {end}")
c1, c2, c3, c4 = st.columns(4)
c1.metric("Latest complaint date in data", meta.get("latest_date_received") or "n/a")
c2.metric("Latest successful API update", (meta.get("latest_api_ingestion") or "none yet")[:16].replace("T", " "))
c3.metric("Serving layer refreshed", (meta.get("serving_refreshed_at") or "n/a")[:16].replace("T", " "))
quality = meta.get("quality_status", "unknown")
c4.metric("Data quality", {"passed": "Passed", "passed_with_warnings": "Passed with warnings"}.get(quality, quality))
with st.expander("Limitations - read before interpreting", expanded=False):
    st.markdown(LIMITATIONS)

try:
    trend = da.mark_partial(da.trend(db, f, granularity), meta.get("latest_date_received"), granularity)
except PyMongoError:
    st.error("The database stopped responding. Refresh the page once it is available again.")
    st.stop()

if trend.empty:
    empty_notice()
    st.stop()

total = int(trend["complaints"].sum())
yes, no = int(trend["timely_yes"].sum()), int(trend["timely_no"].sum())
valid_n = int(trend["interval_valid_n"].sum())

tabs = st.tabs(["Overview & trends", "Issues", "Geography & companies", "Company responses", "Data quality"])

# ------------------------------------------------------------------ 1 overview
with tabs[0]:
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Complaints (distinct IDs)", f"{total:,}")
    k2.metric("Timely response", f"{yes / (yes + no) * 100:.1f}%" if yes + no else "n/a",
              help=f"Valid Yes / (Yes + No). Missing or invalid: {int(trend['timely_missing_or_invalid'].sum()):,}")
    k3.metric("Avg receipt-to-referral", f"{trend['interval_days_sum'].sum() / valid_n:.1f} days" if valid_n else "n/a",
              help=f"Valid intervals only. Negative: {int(trend['interval_negative_n'].sum())}, "
                   f"missing: {int(trend['interval_missing_n'].sum())}")
    k4.metric("Periods shown", f"{len(trend)} {granularity.lower()}s")
    plot = trend.assign(status=trend["partial"].map({True: "Partial period", False: "Complete period"}))
    fig = px.bar(plot, x="period", y="complaints", color="status", title=f"Complaints per {granularity.lower()}",
                 color_discrete_map={"Complete period": PRIMARY, "Partial period": "#BBBBBB"},
                 labels={"complaints": "Complaints", "period": granularity})
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Grey bars are partial periods (latest data and CFPB publication lag) - do not compare them directly.")
    fig2 = px.line(trend, x="period", y="timely_pct", markers=True, title="Timely response % (valid Yes / Yes + No)",
                   labels={"timely_pct": "Timely %", "period": granularity}, color_discrete_sequence=[PALETTE[2]])
    st.plotly_chart(fig2, use_container_width=True)
    with st.expander("Table"):
        st.dataframe(trend[["period", "complaints", "change_pct", "timely_pct", "avg_interval_days", "partial"]],
                     hide_index=True, use_container_width=True)

# ------------------------------------------------------------------ 2 issues
with tabs[1]:
    by_group = st.toggle("Group issues across the 2017 label change", value=False,
                         help="Uses the team's mapping in config/option.json; original labels are preserved.")
    iss = da.issues(db, f, by_group)
    key = "issue_group" if by_group else "issue"
    if iss.empty:
        empty_notice()
    else:
        st.plotly_chart(bar(iss, key, "complaints", "Leading issues (count, label = share of selection)"),
                        use_container_width=True)
        st.subheader("Sub-issues")
        st.caption("Some issues have no sub-issue by CFPB design; these show as '(no sub-issue)'.")
        sub = da.sub_issues(db, f)
        if not sub.empty:
            st.dataframe(sub.rename(columns={"complaints": "Complaints", "share_pct": "Share %"}),
                         hide_index=True, use_container_width=True)

# ------------------------------------------------------------------ 3 geography & companies
with tabs[2]:
    left, right = st.columns(2)
    stt = da.states(db, f)
    with left:
        if stt.empty:
            empty_notice()
        else:
            st.plotly_chart(bar(stt.head(20), "state", "complaints", "Top 20 states (share of selection)"),
                            use_container_width=True)
            st.caption("Not adjusted for population or number of mortgages. '(missing)' = state not provided.")
    with right:
        ch = da.channels(db, f)
        if not ch.empty:
            st.plotly_chart(bar(ch, "submitted_via", "complaints", "Submission channel"), use_container_width=True)
    st.subheader("Companies with the most complaints in the selection")
    st.caption("Complaint counts reflect company size and product mix; this is not a quality ranking.")
    comp = da.companies(db, f, total)
    if not comp.empty:
        st.dataframe(comp[["company", "complaints", "share_pct", "timely_pct", "monetary_relief_pct"]]
                     .rename(columns={"share_pct": "Share of all %", "timely_pct": "Timely %",
                                      "monetary_relief_pct": "Monetary relief %"}).round(1),
                     hide_index=True, use_container_width=True)

# ------------------------------------------------------------------ 4 responses
with tabs[3]:
    resp = da.responses(db, f)
    if resp.empty:
        empty_notice()
    else:
        st.plotly_chart(bar(resp, "company_response", "complaints", "Company response categories"),
                        use_container_width=True)
        sp = da.sub_products(db, f)
        st.subheader("Comparison by sub-product group")
        st.caption("Raw counts and percentages within each group are shown together.")
        st.dataframe(sp[["sub_product_group", "complaints", "share_pct", "timely_pct", "avg_interval_days"]]
                     .rename(columns={"share_pct": "Share of selection %", "timely_pct": "Timely %",
                                      "avg_interval_days": "Avg receipt-to-referral days"}).round(1),
                     hide_index=True, use_container_width=True)
        spr = da.sub_product_responses(db, f)
        if not spr.empty:
            fig = px.bar(spr, x="share_within_group_pct", y="sub_product_group", color="company_response",
                         orientation="h", title="Response mix within each sub-product group (%)",
                         color_discrete_sequence=PALETTE, labels={"share_within_group_pct": "% of group"},
                         hover_data=["complaints"])
            st.plotly_chart(fig, use_container_width=True)

# ------------------------------------------------------------------ 5 quality
with tabs[4]:
    report = da.latest_quality_report(db)
    st.write(f"Curated run: `{meta.get('curated_run_id')}` | records served: {meta.get('curated_count', 0):,}")
    if report:
        st.subheader("Quality checks")
        st.dataframe([{k: c.get(k) for k in ("check", "severity", "passed", "value", "rule")}
                      for c in report.get("checks", [])], hide_index=True, use_container_width=True)
        st.subheader("Count reconciliation")
        st.json(report.get("reconciliation", {}))
        st.subheader("Field completeness")
        comp_rows = [{"field": k, "missing": v["missing"], "completeness": round(v["completeness"] * 100, 1),
                      "note": v.get("note", "")} for k, v in report.get("completeness", {}).items()]
        st.dataframe(comp_rows, hide_index=True, use_container_width=True)
    else:
        st.info("No quality report loaded yet.")
