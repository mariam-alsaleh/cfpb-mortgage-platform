"""Generate the small SYNTHETIC development sample used by tests and the dev pipeline.

The records follow the official CFPB CSV/API layout but every value is
synthetic (fictional company names, random ZIP prefixes). Known bad records are
injected on purpose so the quality checks can be shown to detect them:

  * BAD-1  invalid date_received          ("2023-02-30")    -> rejected
  * BAD-2  missing Complaint ID                              -> rejected
  * BAD-3  duplicate Complaint ID with a changed response    -> deduplicated
  * BAD-4  negative receipt-to-referral interval             -> flagged
  * BAD-5  invalid state code ("ZZ")                         -> flagged
  * BAD-6  timely flag "Maybe"                               -> flagged
  * BAD-7  old MM/DD/YYYY date format                        -> parsed

Run:  python -m tests.fixtures.generate_fixtures
"""
from __future__ import annotations

import csv
import json
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).parent
CSV_HEADER = ["Date received", "Product", "Sub-product", "Issue", "Sub-issue", "Consumer complaint narrative",
              "Company public response", "Company", "State", "ZIP code", "Tags", "Consumer consent provided?",
              "Submitted via", "Date sent to company", "Company response to consumer", "Timely response?",
              "Consumer disputed?", "Complaint ID"]

COMPANIES = ["Northfield Home Loans", "Harbour Mortgage Servicing", "Cedar Ridge Bank", "Bluewater Lending",
             "Summit Federal Credit", "Granite Trust Mortgage"]
SUB_PRODUCTS_NEW = ["Conventional home mortgage", "FHA mortgage", "VA mortgage",
                    "Home equity loan or line of credit (HELOC)", "Reverse mortgage", "Other type of mortgage"]
SUB_PRODUCTS_OLD = ["Conventional fixed mortgage", "Conventional adjustable mortgage (ARM)", "FHA mortgage",
                    "Other mortgage", "Home equity loan or line of credit"]
ISSUES_NEW = {
    "Trouble during payment process": ["Problem with escrow", "Payment not credited", "Problem with fees"],
    "Struggling to pay mortgage": ["Foreclosure", "Loan modification", "Forbearance"],
    "Applying for a mortgage or refinancing an existing mortgage": ["Application denied", "Delay in application"],
    "Closing on a mortgage": ["Unexpected closing costs", "Trying to communicate with the company"],
    "Incorrect information on your report": ["Information belongs to someone else"],
}
ISSUES_OLD = ["Loan servicing, payments, escrow account", "Loan modification,collection,foreclosure",
              "Application, originator, mortgage broker", "Settlement process and costs", "Other"]
STATES = ["CA", "TX", "FL", "NY", "GA", "IL", "PA", "OH", "NC", "WA", "AZ", "NJ", "MI", "VA", "CO", None]
CHANNELS = ["Web", "Web", "Web", "Referral", "Phone", "Postal mail", "Fax", "Email"]
RESPONSES = ["Closed with explanation", "Closed with explanation", "Closed with explanation",
             "Closed with monetary relief", "Closed with non-monetary relief", "Untimely response"]


def _record(rng: random.Random, cid: int, received: date, product: str = "Mortgage") -> dict:
    old = received < date(2017, 4, 24)
    if old:
        issue, sub_issue = rng.choice(ISSUES_OLD), ""
        sub_product = rng.choice(SUB_PRODUCTS_OLD)
    else:
        issue = rng.choice(list(ISSUES_NEW))
        sub_issue = rng.choice(ISSUES_NEW[issue])
        sub_product = rng.choice(SUB_PRODUCTS_NEW)
    sent = received + timedelta(days=rng.choice([0, 0, 0, 1, 1, 2, 3, 7, 14]))
    response = rng.choice(RESPONSES)
    state = rng.choice(STATES)
    return {
        "Date received": received.isoformat(), "Product": product, "Sub-product": sub_product,
        "Issue": issue, "Sub-issue": sub_issue, "Consumer complaint narrative": "",
        "Company public response": "", "Company": rng.choice(COMPANIES), "State": state or "",
        "ZIP code": "" if rng.random() < 0.05 else f"{rng.randint(100, 999)}XX",
        "Tags": rng.choice(["", "", "", "", "Older American", "Servicemember"]),
        "Consumer consent provided?": rng.choice(["Consent provided", "Consent not provided", "N/A"]),
        "Submitted via": rng.choice(CHANNELS), "Date sent to company": sent.isoformat(),
        "Company response to consumer": response,
        "Timely response?": "No" if response == "Untimely response" else "Yes",
        "Consumer disputed?": "N/A", "Complaint ID": str(cid),
    }


def build_csv_rows(seed: int = 7) -> list[dict]:
    rng = random.Random(seed)
    rows, cid = [], 1_000_000
    start = date(2015, 1, 1)
    for i in range(360):
        received = start + timedelta(days=rng.randint(0, (date(2025, 12, 31) - start).days))
        rows.append(_record(rng, cid + i, received))
    for i in range(40):  # out-of-scope products (filtered, not rejected)
        r = _record(rng, cid + 1000 + i, date(2024, 1, 1) + timedelta(days=i))
        r["Product"] = rng.choice(["Credit card", "Debt collection", "Student loan"])
        if r["Product"] == "Debt collection":
            r["Sub-product"] = "Mortgage debt"
        rows.append(r)
    # --- injected known-bad records ---
    bad1 = _record(rng, 1_900_001, date(2023, 2, 1)); bad1["Date received"] = "2023-02-30"
    bad2 = _record(rng, 1_900_002, date(2023, 3, 1)); bad2["Complaint ID"] = ""
    bad3 = dict(rows[0]); bad3["Company response to consumer"] = "Closed with monetary relief"  # same ID
    bad4 = _record(rng, 1_900_004, date(2023, 5, 10)); bad4["Date sent to company"] = "2023-05-01"
    bad5 = _record(rng, 1_900_005, date(2023, 6, 1)); bad5["State"] = "ZZ"
    bad6 = _record(rng, 1_900_006, date(2023, 7, 1)); bad6["Timely response?"] = "Maybe"
    bad7 = _record(rng, 1_900_007, date(2016, 8, 15)); bad7["Date received"] = "08/15/2016"
    rows += [bad1, bad2, bad3, bad4, bad5, bad6, bad7]
    return rows


def write_csv(rows: list[dict], path: Path) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_HEADER)
        writer.writeheader()
        writer.writerows(rows)


def api_response(records: list[dict], total: int | None = None) -> dict:
    """Shape matches the live API (hits.total.value, hits.hits[]._source, _meta)."""
    hits = []
    for r in records:
        src = {
            "product": r["Product"], "sub_product": r["Sub-product"] or None, "issue": r["Issue"],
            "sub_issue": r["Sub-issue"] or None, "company": r["Company"], "state": r["State"] or None,
            "zip_code": r["ZIP code"] or None, "tags": r["Tags"] or None, "submitted_via": r["Submitted via"],
            "company_response": r["Company response to consumer"], "timely": r["Timely response?"],
            "company_public_response": None, "complaint_id": r["Complaint ID"],
            "date_received": f"{r['Date received']}T14:05:00.000Z",
            "date_sent_to_company": f"{r['Date sent to company']}T16:30:00.000Z",
        }
        ms = int(datetime.fromisoformat(f"{r['Date received']}T14:05:00+00:00").timestamp() * 1000) \
            if r["Date received"][:4].isdigit() else 0
        hits.append({"_index": "complaint-public-v1", "_id": r["Complaint ID"], "_score": None, "_source": src,
                     "sort": [ms, r["Complaint ID"]]})
    return {"took": 5, "timed_out": False,
            "hits": {"total": {"value": len(records) if total is None else total, "relation": "eq"},
                     "max_score": None, "hits": hits},
            "_meta": {"license": "CC0", "last_updated": datetime.now(timezone.utc).isoformat()}}


def build_api_records(seed: int = 11, n: int = 25, end: date = date(2026, 11, 20)) -> list[dict]:
    rng = random.Random(seed)
    return [_record(rng, 2_000_000 + i, end - timedelta(days=rng.randint(0, 14))) for i in range(n)]


def main() -> None:
    write_csv(build_csv_rows(), HERE / "sample_complaints.csv")
    recs = build_api_records()
    # include one record that also exists in the CSV sample with an updated response
    (HERE / "api_response_sample.json").write_text(json.dumps(api_response(recs), indent=1))
    print("fixtures written")


if __name__ == "__main__":
    main()
