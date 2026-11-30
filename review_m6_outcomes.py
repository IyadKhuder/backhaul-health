import pandas as pd

queue = pd.read_csv(
    "fixtures/m6_offline_reference.tsv",
    sep="\t",
    dtype={"mw_connection_no": "string"},
)
outcomes = pd.read_csv(
    "fixtures/m6_observed_outcomes.tsv",
    sep="\t",
    dtype={"mw_connection_no": "string"},
)

review = (
    queue.sort_values("baseline_rank")
    .head(10)
    .merge(
        outcomes[
            ["mw_connection_no", "score_date", "failure_on_d1"]
        ],
        on=["mw_connection_no", "score_date"],
        how="left",
        validate="one_to_one",
    )
)

print("M6 · Top-ten observed outcomes")
print(
    review[
        ["baseline_rank", "mw_connection_no", "max_error_second", "failure_on_d1"]
    ].to_string(index=False)
)