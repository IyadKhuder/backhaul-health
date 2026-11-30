# backhaul-health

**Predicting Mobile Backhaul Link Failures with Kafka and Flink**

At the end of each day, a network operations engineer can inspect only a limited number of microwave backhaul links. This project asks which links to prioritize for inspection because they are at risk of a recorded radio-link failure on the following calendar day.

**Project status — 30 November 2026.** The M5 chronological backtest and M6 held-out replay are complete. M7 is packaging the work for a reproducible portfolio release.

## Data and prediction target

The project uses Turkcell’s public Region A data from the [ITU AI/ML in 5G Challenge](https://github.com/Turkcell/ITU-AIMLin5GChallenge-2021). The historical KPI table contains 1,992,986 measurements across 726 observed dates, from 31 December 2018 through 25 December 2020.

The inspection unit is a connection (`mw_connection_no`). A connection can have several measurement rows on the same day. For example, on 2 January 2019, connection `230,321` had two measurements. One reported a radio-link failure (`rlf = True`) and the other reported `False`. The connection therefore had a recorded failure that day.

A connection enters the scoring pool when it is observed on day D and all its failure flags are clear. Its outcome is positive if any measurement reports a failure on D+1, clear if it is observed with all flags clear, and unknown if the connection has no observation on that calendar day.

| Region A audit | Connection-days |
| --- | ---: |
| Clear on D and eligible for scoring | 959,307 |
| Recorded failure on D+1 | 886 |
| Observed clear on D+1 | 947,070 |
| D+1 outcome unknown | 11,351 |

## Working pipeline

1. **Python → Kafka.** The producer reads historical KPI measurements and publishes one JSON event per observed connection-day to `backhaul-link-kpis`. The Kafka key is the connection number. Each event carries its observation date, a deterministic event ID, and its individual measurements.
2. **Kafka → Flink SQL.** Flink reads a bounded range of Kafka offsets, expands the measurements, and calculates daily features. These include the daily maximum error seconds, the change from the previous calendar day, and the mean daily maximum over a three-calendar-day window. A coverage count records how many days contributed to that mean.
3. **Flink SQL → Kafka → Python.** Flink publishes scoring features to `backhaul-link-features`. A Python consumer matches each record to the pandas reference by connection and scoring date, checking the Kafka key, counts, numeric values, and missing values. Next-day outcomes are kept separate from the scoring messages.

## Verified replay

The expanded fixture contains **9 connection-day events and 30 underlying measurements**. It produces **4 scoring records** covering a next-day failure, clear outcomes, and a missing outcome.

The fixture also tests what a gap means in practice. Connection `1,338,999` was observed on 21 March and then on 24 March 2019. The 21 March score has an unknown next-day outcome. The 24 March score has a known clear next-day outcome, but its previous-day feature is missing because there was no observation on 23 March.

Across two replay runs, Flink read 17 Kafka records and retained 9 distinct events. The bounded calculation kept an 18 March observation that arrived after the 25 March observation and assigned it to the correct calendar window. All four published feature records matched pandas.

## Evaluation and M6 demo

The M5 chronological backtest trains on 2019 outcomes and evaluates on 2020 outcomes (1 January–26 December, across 361 scoring dates). At an inspection budget of 10 links per day, the recent-error baseline and logistic regression each captured 4 of 389 eligible known failures. The rule-based baseline had slightly higher average precision (0.001082 versus 0.000881), while both methods captured few failures.

The M6 queue uses the rule-based `recent-error-baseline-v1`, which ranks links by `max_error_second`; logistic regression remains a comparison. Its replay uses scoring date 2020-02-03 and forecast date 2020-02-04. We selected this historical date retrospectively after checking outcomes, so it demonstrates the end-to-end queue and outcome-reveal workflow. The chronological M5 backtest is the stronger evidence for comparing the methods.

### M5 chronological backtest

The model was fitted on known outcomes dated in 2019 and evaluated on the
partial-year 2020 holdout (1 January–26 December outcomes; 361 scoring dates).
At up to 10 inspections per day, both methods ranked the full eligible pool,
including candidates whose next-day outcome was unknown. Precision and recall
use only candidates with known outcomes; unknown selected outcomes are reported
separately.

| Method | Selected | Known inspected | Failures captured | False alarms | Unknown outcomes | Missed failures | Precision | Recall | Average precision |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Recent-error baseline (`max_error_second`) | 3,610 | 3,525 | 4 | 3,521 | 85 | 385 | 0.1135% | 1.0283% | 0.001082 |
| Logistic regression | 3,610 | 3,528 | 4 | 3,524 | 82 | 385 | 0.1134% | 1.0283% | 0.000881 |

The recent-error baseline had higher average precision in this holdout, while
both methods captured the same four failures at the 10-per-day budget. The
results do not show a useful improvement from logistic regression. Failures
were rare among known outcomes (389 of 464,461, or about 0.084%), and unknown
outcomes among selected candidates were not counted as either hits or false
alarms.

## M6 · Score and review

M6 replays one held-out scoring date through Kafka and Flink, scores the
resulting features in Python, and reviews the forecast in Elasticsearch and
Kibana.

### Held-out replay

- Scoring date: 2020-02-03
- Forecast date: 2020-02-04
- Eligible candidates: 1,356
- Scorer: `recent-error-baseline-v1`, using `max_error_second`
- Flink features matched the pandas reference for all 1,356 candidates, and
  the full ranking matched.
- The logistic regression remains a comparison. The M5 backtest gave the
  recent-error baseline a small average-precision edge; it did not establish
  that logistic regression was superior.

### Reproduce the M6 ranking and review

The verified M6 run scores 1,356 eligible candidates for 2020-02-04 using KPI data through 2020-02-03. It reads raw records from `backhaul-m6-kpis` partition 0, offsets `[0, 4064)`, and feature records from `backhaul-m6-features` partition 0, offsets `[0, 1356)`.

#### Fresh isolated replay recipe

> **Separate fresh setup only.** This recipe is for a separate broker with empty, single-partition `backhaul-m6-kpis` and `backhaul-m6-features` topics. The scripts use fixed offset ranges, and publishing appends records. Do not run this recipe against a broker that already contains M6 data. For an existing broker, use the previously verified results.

Follow [local setup](docs/local-setup.md) and make sure the Region A archive is available at the path expected by `prepare_m6_replay.py`. From the project root, preview the selected replay:

```bash
python prepare_m6_replay.py
```

Only on the separate fresh setup described above, publish the input batch once:

```bash
python prepare_m6_replay.py --publish
```

In the connector-enabled Flink SQL Client, execute `sql/m6_read.sql`, `sql/m6_features.sql`, and `sql/m6_feature_read.sql` in that order. The first file checks the bounded raw input, the second builds and publishes the features, and the third reads the resulting feature batch.

Compare the 1,356 Flink feature rows and their full ranking against the pandas reference, then write the outcome-free forecasts:

```bash
python verify_m6_features.py
python score_features.py
```

Start Elasticsearch and Kibana, then index the forecasts:

```bash
docker compose up -d
python index_m6_forecasts.py
```

Review the pre-outcome queue in Kibana before revealing labels. Then reconcile the outcomes:

```bash
python record_m6_outcomes.py
python review_m6_outcomes.py
```

The completed one-date replay matched all 1,356 feature rows and the full baseline ranking against pandas. The top-ten queue captured its only known failure at rank 1. Because the full candidate set contains one unknown outcome, the queue contains at least eight known non-failures (false alarms); the unknown remains unclassified. This date has no known missed failure.

### Outcome reveal and replay safety

Forecasts are indexed in `backhaul-forecasts-v1` with deterministic document
IDs. Before revealing outcomes, the 1,356 pending forecasts were copied to
`backhaul-forecasts-pre-outcome-v1`, then the archive index was write-blocked.

The outcome file contains 1,355 known labels: one failure and 1,354
non-failures. One candidate outcome was unknown and remains pending. The
failure was connection `345,899`, ranked first.

Replaying the same feature range kept the forecast index at 1,356 documents.
The indexer updates forecast fields on existing IDs and uses `pending` only
when inserting a missing document, preserving outcomes already recorded.

### Kibana review

Saved Discover sessions:

- `M6 Inspection Queue — 2020-02-04 — Pre-outcome`
- `M6 Outcome Review — 2020-02-04`
- `M6 Link Review — 345,899 — 2020-02-04`

The link review shows the forecast, recent feature values, and recorded
outcome for connection `345,899`. The indexed demo covers one scoring date;
it is a link-level review with recent-feature context, not a multi-date
forecast timeline.

## Limitations

- The 2020 holdout contains 389 failures among 464,461 known eligible outcomes (about 0.084%). At ten inspections per day, the baseline captured four of those failures; its precision was 0.1135% and recall was 1.0283%. The ranking comparison therefore shows a small baseline advantage over logistic regression, not strong operational performance.
- The M6 date was selected retrospectively after checking outcomes. It demonstrates the pipeline and review workflow; the M5 chronological holdout is the stronger evidence for comparing ranking methods.
- The KPI records are daily summaries. The pipeline assumes a day-D record is available at the close of D; the underlying collection interval is not specified in the published data.
- The project evaluates recorded failure labels. It does not estimate prevented downtime or maintenance savings because intervention records are unavailable.


## Repository guide

| File | Purpose |
| --- | --- |
| [Local setup](docs/local-setup.md) | Python environment, Kafka broker, Flink SQL client, and connector setup |
| [Data feasibility audit](docs/data-feasibility.md) | Connection identifiers, calendar coverage, failure labels, and chronological splits |
| [Original fixture replay](docs/fixture-replay.md) | First eight-event replay and its verified Kafka offset range |
| [Pandas reference](build_daily_reference.py) | Build connection-day features and the expected fixture rows |
| [Replay producer](replay_fixture.py) | Preview or publish the historical fixture |
| [Flink session SQL](sql/fixture_session.sql) | Define the bounded Kafka source and feature views |
| [Flink feature publisher](sql/publish_fixture_features.sql) | Publish scoring features to Kafka |
| [Feature verification](verify_fixture_features.py) | Compare the published records with the pandas fixture |
| [`compose.yaml`](compose.yaml) | Runs the local Elasticsearch and Kibana services. |
| [M6 replay preparation](prepare_m6_replay.py) | Prepares held-out raw events and, when explicitly requested, publishes them to Kafka. |
| [M6 raw-event check](sql/m6_read.sql) | Reads and checks the bounded held-out raw events in Flink. |
| [M6 feature job](sql/m6_features.sql) | Builds and publishes the held-out Flink features. |
| [M6 feature readback](sql/m6_feature_read.sql) | Reads the published M6 feature rows. |
| [M6 parity check](verify_m6_features.py) | Compares Flink features and ranking with the pandas reference. |
| [M6 scorer](score_features.py) | Scores Flink feature rows and writes outcome-free forecasts. |
| [M6 forecast indexer](index_m6_forecasts.py) | Upserts forecasts into Elasticsearch using deterministic IDs. |
| [M6 outcome recorder](record_m6_outcomes.py) | Adds known outcomes to existing forecast documents. |
| [M6 outcome review](review_m6_outcomes.py) | Checks the ranked queue against its separately stored outcomes. |
| [`fixtures/m6_offline_reference.tsv`](fixtures/m6_offline_reference.tsv) | Outcome-free held-out queue used for parity checks. |
| [`fixtures/m6_observed_outcomes.tsv`](fixtures/m6_observed_outcomes.tsv) | Known outcomes kept separate for the post-forecast reveal. |

## Data attribution

The dataset was introduced by Semih Aktaş, Hande Alemdar, and Salih Ergüt in *Towards 5G and beyond radio link diagnosis: Radio link failure prediction by using historical weather, link parameters*, Computers & Electrical Engineering, 2022. [Paper DOI](https://doi.org/10.1016/j.compeleceng.2022.107742)
