import json
from math import isclose

import pandas as pd
from kafka import KafkaConsumer, TopicPartition


topic = "backhaul-m6-features"
reference = pd.read_csv(
    "fixtures/m6_offline_reference.tsv",
    sep="\t",
    dtype={"mw_connection_no": str},
)
reference["score_date"] = pd.to_datetime(
    reference["score_date"]
).dt.strftime("%Y-%m-%d")

keys = ["mw_connection_no", "score_date"]
counts = ["observed_rows", "days_with_kpi_3d"]
metrics = [
    "max_error_second",
    "prev_day_max_error_second",
    "error_second_change_1d",
    "avg_max_error_second_3d",
]
feature_fields = set(keys + counts + ["score_date"] + metrics)

expected = reference.set_index(keys)
if not expected.index.is_unique:
    raise ValueError("Duplicate connection and score date in offline reference")

partition = TopicPartition(topic, 0)
consumer = KafkaConsumer(
    bootstrap_servers="127.0.0.1:9092",
    group_id=None,
    enable_auto_commit=False,
    auto_offset_reset="none",
    consumer_timeout_ms=10_000,
)

seen = set()
actual_rows = []

try:
    consumer.assign([partition])
    consumer.seek(partition, 0)

    for offset in range(len(reference)):
        record = next(consumer, None)
        if record is None or record.offset != offset:
            raise ValueError(
                f"Expected feature offset {offset}, got "
                f"{None if record is None else record.offset}"
            )

        row = json.loads(record.value)
        if set(row) != feature_fields:
            raise ValueError(
                f"Unexpected feature fields at offset {offset}: {sorted(row)}"
            )

        key = (row["mw_connection_no"], row["score_date"])
        if record.key != key[0].encode("utf-8"):
            raise ValueError(f"Kafka key mismatch at offset {offset}")
        if key in seen or key not in expected.index:
            raise ValueError(f"Duplicate or unexpected feature row: {key}")

        target = expected.loc[key]

        for column in counts:
            if type(row[column]) is not int or row[column] != int(target[column]):
                raise ValueError(
                    f"{key} {column}: got {row[column]}, "
                    f"expected {target[column]}"
                )

        for column in metrics:
            actual = row[column]
            wanted = target[column]

            if pd.isna(wanted):
                matches = actual is None
            else:
                matches = (
                    type(actual) in (int, float)
                    and isclose(
                        float(actual),
                        float(wanted),
                        rel_tol=0.0,
                        abs_tol=1e-9,
                    )
                )

            if not matches:
                raise ValueError(
                    f"{key} {column}: got {actual}, expected {wanted}"
                )

        seen.add(key)
        actual_rows.append(row)
finally:
    consumer.close()

if seen != set(expected.index):
    raise ValueError(f"Missing feature rows: {set(expected.index) - seen}")

actual_order = [
    row["mw_connection_no"]
    for row in sorted(
        actual_rows,
        key=lambda row: (
            row["score_date"],
            -float(row["max_error_second"]),
            row["mw_connection_no"],
        ),
    )
]
expected_order = reference.sort_values("baseline_rank")[
    "mw_connection_no"
].tolist()

if actual_order != expected_order:
    first_difference = next(
        i
        for i, pair in enumerate(zip(actual_order, expected_order), start=1)
        if pair[0] != pair[1]
    )
    raise ValueError(
        f"Ranking differs at position {first_difference}: "
        f"Flink={actual_order[first_difference - 1]}, "
        f"pandas={expected_order[first_difference - 1]}"
    )

print(
    f"M6 · Verified {len(seen)} Flink feature rows against the "
    "pandas reference"
)
print(f"M6 · Full baseline ranking matches for {len(actual_order)} candidates")
print("M6 · Top 10 connection IDs:")
print("\n".join(actual_order[:10]))