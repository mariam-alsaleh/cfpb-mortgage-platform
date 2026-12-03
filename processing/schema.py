"""Source and curated schemas.

The historical CSV and the API use different field names. Both are mapped to
one canonical (snake_case) raw schema before any processing, so a single
transformation produces the common curated schema.
"""
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

# canonical raw field -> official CSV header
CSV_COLUMNS = {
    "date_received_raw": "Date received",
    "product": "Product",
    "sub_product": "Sub-product",
    "issue": "Issue",
    "sub_issue": "Sub-issue",
    "consumer_complaint_narrative": "Consumer complaint narrative",
    "company_public_response": "Company public response",
    "company": "Company",
    "state": "State",
    "zip_code": "ZIP code",
    "tags": "Tags",
    "consumer_consent_provided": "Consumer consent provided?",
    "submitted_via": "Submitted via",
    "date_sent_to_company_raw": "Date sent to company",
    "company_response": "Company response to consumer",
    "timely_raw": "Timely response?",
    "consumer_disputed": "Consumer disputed?",
    "complaint_id_raw": "Complaint ID",
}

# canonical raw field -> API `_source` key
API_FIELDS = {
    "date_received_raw": "date_received",
    "product": "product",
    "sub_product": "sub_product",
    "issue": "issue",
    "sub_issue": "sub_issue",
    "company_public_response": "company_public_response",
    "company": "company",
    "state": "state",
    "zip_code": "zip_code",
    "tags": "tags",
    "consumer_consent_provided": "consumer_consent_provided",
    "submitted_via": "submitted_via",
    "date_sent_to_company_raw": "date_sent_to_company",
    "company_response": "company_response",
    "timely_raw": "timely",
    "consumer_disputed": "consumer_disputed",
    "complaint_id_raw": "complaint_id",
}

REQUIRED_CSV_COLUMNS = [
    "Date received", "Product", "Sub-product", "Issue", "Sub-issue", "Company", "State",
    "ZIP code", "Submitted via", "Date sent to company", "Company response to consumer",
    "Timely response?", "Complaint ID",
]

# Canonical raw columns that flow into processing (narrative is dropped: NLP is out of scope)
CANONICAL_RAW = [c for c in CSV_COLUMNS if c != "consumer_complaint_narrative"]
LINEAGE_COLUMNS = ["data_source", "source_run_id", "raw_path", "ingested_at"]

API_SOURCE_SCHEMA = StructType([StructField(v, StringType(), True) for v in API_FIELDS.values()])
API_RESPONSE_SCHEMA = StructType([
    StructField("hits", StructType([
        StructField("hits", ArrayType(StructType([
            StructField("_id", StringType(), True),
            StructField("_source", API_SOURCE_SCHEMA, True),
        ])), True),
    ]), True),
])


def csv_schema(header: list[str]) -> StructType:
    """Explicit all-string schema built from the validated header (types are parsed later)."""
    return StructType([StructField(name, StringType(), True) for name in header])


def validate_csv_header(header: list[str]) -> None:
    missing = [c for c in REQUIRED_CSV_COLUMNS if c not in header]
    if missing:
        raise ValueError(f"CSV schema changed: missing required columns {missing}")


US_STATES_AND_TERRITORIES = {
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "DC", "FL", "GA", "HI", "ID", "IL", "IN", "IA",
    "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ", "NM",
    "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA",
    "WV", "WI", "WY",
    # territories, freely associated states and military mail codes used in the CFPB data
    "PR", "GU", "VI", "AS", "MP", "UM", "FM", "MH", "PW", "AA", "AE", "AP",
}
