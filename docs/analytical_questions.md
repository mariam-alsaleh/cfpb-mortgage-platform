# Analytical questions — Option 3 Mortgages

Intended user: a policy analyst at a public-interest organisation who monitors mortgage complaints.

| # | Question | Measures | Dashboard view | Notes |
|---|---|---|---|---|
| Q1 | How has the yearly volume of published mortgage complaints changed, and which years show the largest shifts? | complaints per year, % change | Overview & trends (Year) | partial years labelled, excluded from change comparisons |
| **Q2 (demo)** | What is the mix of mortgage issues, and how has the share of *struggling to pay / loss mitigation* complaints changed over time, across the 2017 label change? | issue counts and shares within year | Issues (group toggle on) | issue groups are an approximation; originals preserved |
| Q3 | Which states account for the largest shares, and how much data has no state? | complaints and share by state; missing state | Geography & companies | not population-adjusted |
| **Q4 (demo)** | How do company response categories and the timely-response % differ across mortgage sub-product groups? | counts and within-group % by response; timely % | Company responses | raw counts shown next to percentages |
| Q5 | How has the receipt-to-referral interval changed over time, and how many intervals are negative or missing? | mean days over valid intervals; negative/missing counts | Overview KPIs + analysis output | not the company's resolution time |

Outputs: `make analysis` → `analytics/outputs/*.csv` and `analytics/outputs/findings.md`.
Every number in the report should come from these files.

## Demo script for the two pre-declared questions

* **Q2:** Issues tab → turn on "Group issues across the 2017 label change" → set the period to the last
  five complete years → read the leading groups and shares. Then narrow the period to one year and compare.
* **Q4:** Company responses tab → read the response categories → check the sub-product table
  (counts + timely %) and the within-group response mix chart. Point out the small groups.
