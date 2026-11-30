import json
from pathlib import Path
from zipfile import ZipFile

import pandas as pd
import argparse

from kafka import KafkaProducer

parser = argparse.ArgumentParser()
parser.add_argument(
    "--publish",
    action="store_true",
    help="Publish the prepared events to Kafka",
)
args = parser.parse_args()

reference_path = Path("fixtures/m6_offline_reference.tsv")
archive_path = Path(
    "data/raw/RLF_Prediction_ITU_AIML_Challenge_Data/RegionA.zip"
)

reference = pd.read_csv(
    reference_path,
    sep="\t",
    dtype={"mw_connection_no": str},
    parse_dates=["score_date"],
)

score_dates = reference["score_date"].drop_duplicates()
if len(score_dates) != 1:
    raise ValueError(f"Expected one scoring date, found {len(score_dates)}")

score_date = score_dates.iloc[0]
connections = reference["mw_connection_no"].drop_duplicates()

required_days = pd.concat(
    [
        pd.DataFrame({"mw_connection_no": connections}).assign(
            datetime=score_date + pd.Timedelta(days=offset)
        )
        for offset in (-2, -1, 0)
    ],
    ignore_index=True,
).drop_duplicates()

keys = ["mw_connection_no", "datetime"]

with ZipFile(archive_path) as archive, archive.open("rl-kpis.tsv") as source:
    kpis = pd.read_csv(
        source,
        sep="\t",
        usecols=[*keys, "mlid", "error_second", "rlf"],
        dtype=str,
        keep_default_na=False,
    )

kpis["datetime"] = pd.to_datetime(kpis["datetime"], format="%Y-%m-%d")
selected = kpis.merge(
    required_days,
    on=keys,
    how="inner",
    validate="many_to_one",
)
selected = selected.sort_values(["datetime", "mw_connection_no", "mlid"])

events = []
failure_flags = {"False": False, "True": True}

for (day, connection), rows in selected.groupby(
    ["datetime", "mw_connection_no"], sort=True
):
    measurements = []

    for row in rows.itertuples(index=False):
        error_text = row.error_second.strip()
        measurements.append(
            {
                "mlid": row.mlid,
                "error_second": float(error_text) if error_text else None,
                "rlf": failure_flags[row.rlf],
            }
        )

    observation_date = day.date().isoformat()
    events.append(
        {
            "schema_version": 1,
            "event_id": f"{connection}|{observation_date}",
            "mw_connection_no": connection,
            "observation_date": observation_date,
            "measurements": measurements,
        }
    )

scoring_day_connections = {
    event["mw_connection_no"]
    for event in events
    if event["observation_date"] == score_date.date().isoformat()
}
missing_scoring_connections = set(connections) - scoring_day_connections

if missing_scoring_connections:
    raise ValueError(
        f"{len(missing_scoring_connections)} offline candidates have no "
        "raw event on the scoring date"
    )

observed_days = pd.Series(
    [event["observation_date"] for event in events]
).value_counts().sort_index()

print("M6 · Pre-outcome replay preview")
print(f"Scoring date: {score_date.date()}")
print(f"Raw dates included: {', '.join(observed_days.index)}")
print(f"Candidates in offline reference: {len(connections)}")
print(f"Requested connection-days: {len(required_days)}")
print(f"Observed connection-days: {len(events)}")
print(f"Raw measurement rows: {len(selected)}")
print("Connection-days by date:")
print(observed_days.to_string())
print("First event preview:")
print(json.dumps(events[0], indent=2, allow_nan=False))

if args.publish:
    topic = "backhaul-m6-kpis"
    producer = KafkaProducer(
        bootstrap_servers="127.0.0.1:9092",
        acks="all",
    )
    offsets = []

    try:
        for event in events:
            receipt = producer.send(
                topic,
                key=event["mw_connection_no"].encode("utf-8"),
                value=json.dumps(event, allow_nan=False).encode("utf-8"),
            ).get(timeout=30)

            if receipt.partition != 0:
                raise ValueError(
                    f"Expected partition 0, got {receipt.partition}"
                )

            offsets.append(receipt.offset)
    finally:
        producer.close()

    print(f"Published {len(offsets)} events to {topic}")
    print(f"Partition 0 offsets: [{offsets[0]}, {offsets[-1] + 1})")