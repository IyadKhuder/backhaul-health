import json
from datetime import date, timedelta
from pathlib import Path
from kafka import KafkaConsumer, TopicPartition


# TOPIC = "backhaul-link-features"
PARTITION = 0
# START_OFFSET = 0
# END_OFFSET = 4
# SCORER_VERSION = "recent-error-baseline-v1"

TOPIC = "backhaul-m6-features"
START_OFFSET = 0
END_OFFSET = 1356
SCORER_VERSION = "recent-error-baseline-v1"
OUTPUT_PATH = Path("data/processed/m6_forecasts.jsonl")


EXPECTED_FIELDS = {
    "mw_connection_no",
    "score_date",
    "observed_rows",
    "max_error_second",
    "prev_day_max_error_second",
    "error_second_change_1d",
    "days_with_kpi_3d",
    "avg_max_error_second_3d",
}

consumer = KafkaConsumer(
    bootstrap_servers="127.0.0.1:9092",
    group_id=None,
    enable_auto_commit=False,
    auto_offset_reset="none",
    consumer_timeout_ms=10_000,
)

scored = []
expected_offset = START_OFFSET
partition = TopicPartition(TOPIC, PARTITION)

try:
    consumer.assign([partition])
    consumer.seek(partition, START_OFFSET)

    for record in consumer:
        if record.offset >= END_OFFSET:
            break
        if record.offset != expected_offset:
            raise ValueError(
                f"Expected offset {expected_offset}, got {record.offset}"
            )

        feature = json.loads(record.value)
        if set(feature) != EXPECTED_FIELDS:
            raise ValueError(
                f"Unexpected fields at offset {record.offset}: "
                f"{sorted(feature)}"
            )

        connection = feature["mw_connection_no"]
        if record.key != connection.encode("utf-8"):
            raise ValueError(f"Kafka key mismatch at offset {record.offset}")

        score_date = date.fromisoformat(feature["score_date"])
        score = float(feature["max_error_second"])
        if score != score:  # Reject NaN.
            raise ValueError(f"Missing baseline score at offset {record.offset}")

        forecast = {
            "document_id": (
                f"{connection}|{score_date.isoformat()}|{SCORER_VERSION}"
            ),
            "mw_connection_no": connection,
            "score_date": score_date.isoformat(),
            "forecast_date": (score_date + timedelta(days=1)).isoformat(),
            "score": score,
            "scorer_version": SCORER_VERSION,
            "features": feature,
        }
        scored.append(forecast)
        expected_offset += 1
finally:
    consumer.close()

if expected_offset != END_OFFSET:
    raise ValueError(
        f"Read through offset {expected_offset}; expected {END_OFFSET}"
    )

scored.sort(
    key=lambda row: (
        row["score_date"],
        -row["score"],
        row["mw_connection_no"],
    )
)

previous_date = None
rank = 0
for row in scored:
    if row["score_date"] != previous_date:
        previous_date = row["score_date"]
        rank = 0
    rank += 1
    row["rank"] = rank

document_ids = [row["document_id"] for row in scored]
if len(set(document_ids)) != len(scored):
    raise ValueError("Duplicate forecast document IDs")

OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
with OUTPUT_PATH.open("w", encoding="utf-8") as output:
    for row in scored:
        output.write(
            json.dumps(row, sort_keys=True, allow_nan=False) + "\n"
        )

print("M6 · Scoring summary")
print(f"Feature rows consumed: {len(scored)}")
print(f"Unique forecast IDs: {len(set(document_ids))}")
print(f"Scorer version: {SCORER_VERSION}")
print(f"Forecast date: {scored[0]['forecast_date']}")
print(f"Saved outcome-free forecasts to {OUTPUT_PATH}")
print("M6 · Top 10 scored forecasts:")
for row in scored[:10]:
    print(
        f"{row['rank']:>2}. {row['mw_connection_no']} "
        f"score={row['score']}"
    )


print(
    f"Scored {len(scored)} feature rows from "
    f"{TOPIC} partition {PARTITION} offsets [{START_OFFSET}, {END_OFFSET})"
)