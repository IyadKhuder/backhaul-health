import csv
from pathlib import Path

from elasticsearch import Elasticsearch, helpers


INDEX_NAME = "backhaul-forecasts-v1"
OUTCOMES_PATH = Path("fixtures/m6_observed_outcomes.tsv")


with OUTCOMES_PATH.open("r", encoding="utf-8", newline="") as file:
    records = list(csv.DictReader(file, delimiter="\t"))

document_ids = [record["document_id"] for record in records]
if len(document_ids) != len(set(document_ids)):
    raise ValueError("Duplicate forecast document IDs in outcome file")

actions = []
for record in records:
    label = int(record["failure_on_d1"])
    if label not in (0, 1):
        raise ValueError(f"Unexpected outcome label: {label}")

    actions.append(
        {
            "_op_type": "update",
            "_index": INDEX_NAME,
            "_id": record["document_id"],
            "doc": {
                "outcome_status": "observed",
                "outcome_date": record["outcome_date"],
                "failure_on_d1": bool(label),
            },
        }
    )

client = Elasticsearch("http://localhost:9200")
try:
    succeeded, errors = helpers.bulk(client, actions, stats_only=True)
    client.indices.refresh(index=INDEX_NAME)

    total = client.count(index=INDEX_NAME)["count"]
    observed = client.count(
        index=INDEX_NAME,
        query={"term": {"outcome_status": "observed"}},
    )["count"]
    pending = client.count(
        index=INDEX_NAME,
        query={"term": {"outcome_status": "pending"}},
    )["count"]

    print("M6 · Outcome update summary")
    print(f"Outcome records read: {len(records)}")
    print(f"Bulk update actions succeeded: {succeeded}")
    print(f"Bulk errors: {errors}")
    print(f"Forecast documents total: {total}")
    print(f"Observed outcomes: {observed}")
    print(f"Still pending: {pending}")

    if errors or total != 1356 or observed != 1355 or pending != 1:
        raise RuntimeError("M6 outcome counts did not match expectations")
finally:
    client.close()