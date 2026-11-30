import json
from pathlib import Path

from elasticsearch import Elasticsearch, helpers


FORECAST_FILE = Path("data/processed/m6_forecasts.jsonl")
INDEX_NAME = "backhaul-forecasts-v1"
ELASTICSEARCH_URL = "http://localhost:9200"

forecasts = []
with FORECAST_FILE.open(encoding="utf-8") as source:
    for line_number, line in enumerate(source, start=1):
        if not line.strip():
            continue

        forecast = json.loads(line)
        required = {
            "document_id",
            "mw_connection_no",
            "score_date",
            "forecast_date",
            "score",
            "scorer_version",
            "rank",
            "features",
        }
        missing = required - set(forecast)
        if missing:
            raise ValueError(
                f"Line {line_number} is missing fields: {sorted(missing)}"
            )

        expected_id = (
            f"{forecast['mw_connection_no']}|"
            f"{forecast['score_date']}|"
            f"{forecast['scorer_version']}"
        )
        if forecast["document_id"] != expected_id:
            raise ValueError(f"Unexpected document ID on line {line_number}")

        if "failure_on_d1" in forecast or "outcome" in forecast:
            raise ValueError(f"Outcome data found on line {line_number}")

        forecasts.append(forecast)

if not forecasts:
    raise ValueError(f"No forecasts found in {FORECAST_FILE}")

if len({row["document_id"] for row in forecasts}) != len(forecasts):
    raise ValueError("Duplicate forecast IDs in the JSONL file")

mapping = {
    "properties": {
        "document_id": {"type": "keyword"},
        "mw_connection_no": {"type": "keyword"},
        "score_date": {"type": "date"},
        "forecast_date": {"type": "date"},
        "score": {"type": "double"},
        "rank": {"type": "integer"},
        "scorer_version": {"type": "keyword"},
        "outcome_status": {"type": "keyword"},
        "features": {
            "properties": {
                "observed_rows": {"type": "integer"},
                "max_error_second": {"type": "double"},
                "prev_day_max_error_second": {"type": "double"},
                "error_second_change_1d": {"type": "double"},
                "days_with_kpi_3d": {"type": "integer"},
                "avg_max_error_second_3d": {"type": "double"},
            }
        },
        "outcome": {
            "properties": {
                "outcome_date": {"type": "date"},
                "failure_on_d1": {"type": "boolean"},
                "revealed_at": {"type": "date"},
            }
        },
    }
}

es = Elasticsearch(ELASTICSEARCH_URL)

try:
    if not es.indices.exists(index=INDEX_NAME):
        es.indices.create(index=INDEX_NAME, mappings=mapping)

    before = es.count(index=INDEX_NAME)["count"]

    actions = []
    for forecast in forecasts:
        upsert_document = {
            **forecast,
            "outcome_status": "pending",
        }
        actions.append(
            {
                "_op_type": "update",
                "_index": INDEX_NAME,
                "_id": forecast["document_id"],
                "doc": forecast,
                "upsert": upsert_document,
            }
        )

    indexed, _ = helpers.bulk(es, actions)
    es.indices.refresh(index=INDEX_NAME)
    after = es.count(index=INDEX_NAME)["count"]

    print("M6 · Elasticsearch forecast indexing")
    print(f"Index: {INDEX_NAME}")
    print(f"Forecast records read: {len(forecasts)}")
    print(f"Bulk actions completed: {indexed}")
    print(f"Documents before: {before}")
    print(f"Documents after: {after}")
    print("Outcome labels indexed: 0")
finally:
    es.close()