# Data Engineering Failure Lab

**A reproducible laboratory for studying data pipeline failures, silent corruption, detection and recovery.**

It breaks a small local pipeline on purpose, lets it recover, and compares every resulting table, row by row, with
a ground truth that was computed independently. The question is not "did the job succeed?" but
**"is the data right?"**.

Many data incidents do not look like failures. A producer resends a file, a field changes its unit, a restart
skips a batch. Nothing raises an error, and the numbers are wrong from then on. The lab makes such incidents
repeatable, so that prevention, detection and recovery can be tested instead of assumed.

**[Open the live demo](https://fernandogt3.github.io/data-engineering-failure-lab/)**: 64 real runs of the lab, in the browser, with nothing to install.

It is an experiment, not a product: it has never processed production data, and does not claim to make a pipeline
reliable.

## What it looks like

![The same crash and restart, with two strategies](docs/images/explorer-compare-light.png)

Two pipelines were killed at the same moment, restarted, and finished successfully. One of them lost ten events,
and reports 2,299.83 in revenue instead of 3,212.60. All captures show real runs, on synthetic data.

## What the experiments show

`failure-lab evaluate` runs the main matrix: 60 experiments, which are every variant of every incident with every
relevant strategy, on the same data. These are four different questions, and
[their answers must not be mixed up](docs/evaluation.md#four-questions-not-one):

| | Baseline | Arrival-order | Resilient | All |
|---|---:|---:|---:|---:|
| Experiments | 28 | 4 | 28 | **60** |
| Ended as [hypothesised beforehand](docs/evaluation.md) | 28 | 4 | 28 | **60** |
| Pipeline finished | 26 | 4 | 28 | **58** |
| Final state is correct | 12 | 0 | 26 | **38** |
| Consumers saw wrong data at some moment | 15 | 4 | 1 | **20** |
| Wrong at some moment, and no alert | 12 | 4 | 0 | **16** |

A confirmed hypothesis is not correct data: many of them predict that a strategy will fail.

- **Finishing says little.** 58 pipelines finished, and 38 left correct data.
- **Recovery can be what does the damage.** Right after a crash, the data was old but correct. The restart
  [made it wrong](docs/incidents/F04-partial-write.md#learnings).
- **Each kind of test sees something else.** Unit tests, constraints and reconciliations
  [noticed different incidents](docs/incidents/F06-wrong-update-key.md#results), and some were noticed by none.
- **The strategy under test fails, too.** It ends up wrong in 2 of 28 cases: a batch that never arrives, and a
  field whose [meaning changes without a word](docs/incidents/F05-schema-drift.md#learnings). In the second one an
  alert came, but [only after consumers had read wrong data](docs/incidents/F05-schema-drift.md#the-alert-that-was-missing).
- **Hypotheses can fail.** In an additional case with other data (seed 255), the damage of F06 repairs itself
  before anybody looks. The lab reports that hypothesis as refuted.

## Incident catalogue

| Incident | Scenario | What it shows |
|---|---|---|
| [F01](docs/incidents/F01-duplicate-batch.md) Duplicate batch | `duplicate-batch` | A resent batch is counted twice |
| [F02](docs/incidents/F02-late-events.md) Late events | `late-events` | Old events overwrite newer ones |
| [F03](docs/incidents/F03-partial-delivery.md) Partial delivery | `partial-delivery` | An incomplete file is taken for a complete one |
| [F03](docs/incidents/F03-partial-delivery.md#a-batch-that-never-arrives) Missing delivery | `missing-delivery` | A batch never arrives, and nobody notices |
| [F04](docs/incidents/F04-partial-write.md) Partial write | `partial-write` | A restart after a crash loses data and reports success |
| [F05](docs/incidents/F05-schema-drift.md) Schema drift | `schema-drift` | A field changes, and becomes a wrong number |
| [F06](docs/incidents/F06-wrong-update-key.md) Wrong update key | `wrong-update-key` | Correct rows are merged into the wrong place |

### In development: streaming and CDC

An optional second lab studies failures that do not exist with files, on real PostgreSQL, Debezium and Kafka. It is
not part of version 0.1.1 or of the demo. [Its documentation](docs/streaming.md) has the design and the instructions.

| Incident | Scenario | What it shows |
|---|---|---|
| [F07](docs/incidents/F07-offset-commit.md) Consumer crash | `consumer-crash` | Zero lag, and records that were lost or counted twice |
| [F08](docs/incidents/F08-cdc-replay.md) CDC replay | `cdc-replay` | A repeated change at a new offset looks like news |
| [F09](docs/incidents/F09-source-transactions.md) Source transactions | `source-transactions` | Readers see states that the source never had |
| [F10](docs/incidents/F10-deletes.md) Deletes and tombstones | `deletes` | An old tombstone deletes a living row |
| [F11](docs/incidents/F11-snapshot.md) Snapshot | `snapshot` | A second snapshot does not say which rows are gone |

## Architecture

```mermaid
flowchart TB
    G[Generator or fixture] --> L[Transit and landing<br/>F01 F02 F03 F05] --> C[Contract and schema]
    C -->|accepted| W[Bronze, Silver, Gold<br/>dbt models and tests] -->|one transaction| P[Published]
    C -->|refused| E[Kept as evidence]
    G --> O[Oracle<br/>plain Python]
    P --> V[Validation<br/>result.json, Explorer]
    O --> V
```

This is the resilient strategy. The controls have no contract, no tests and no published layer. F04 stops the
process between any two of these steps, and F06 changes how dbt writes a table.

The oracle reads the source events *before* the fault is injected, and shares no code with the dbt models. Nothing
it knows is available to the pipeline. [More about the design](docs/architecture.md).

## Strategies compared

| Strategy | Role | What it does |
|---|---|---|
| `baseline` | Control | Appends what arrives, and rebuilds the orders every time |
| `arrival-order` | Control | Incremental upsert: the last delivery to mention an order wins |
| `resilient` | Under test | Checks a contract, recomputes affected orders from their history, tests the result, publishes in one transaction, and reports events that contradict each other |

The controls do what many pipelines do. They are not meant to be bad on purpose, and in some incidents they win.

## Technologies

Python 3.12, [DuckDB](https://duckdb.org) and [dbt Core](https://www.getdbt.com) with dbt-duckdb, on Parquet
files. [Dagster](https://dagster.io) is optional. The Explorer is plain HTML, CSS and JavaScript. Tests run with
pytest and headless Chrome. [uv](https://docs.astral.sh/uv/) installs exact versions from a lock file.

## Quickstart

You need Linux and [uv](https://docs.astral.sh/uv/getting-started/installation/), which also installs Python 3.12 if
it is missing. After that, everything runs locally and offline. No account is needed.

```bash
git clone https://github.com/FernandoGT3/data-engineering-failure-lab.git
cd data-engineering-failure-lab
uv sync --locked
uv run failure-lab compare partial-write
```

This kills the pipeline halfway through a delivery and restarts it twice:

```
                             ground truth        baseline       resilient
order_events rows                      49              39              49
orders rows                            20              18              20
daily_revenue rows                      5               5               5
quarantined_events rows                 0               0               0
paid revenue                      3212.60         2299.83         3212.60
execution                                       succeeded       succeeded
integrity                                        violated      conformant
predicted integrity                              violated      conformant
containment                                       exposed       contained
recovery                                           failed       succeeded
```

`predicted integrity` is the hypothesis, written down before the run. The lab predicted that the baseline would end up
wrong, and it did. So this hypothesis is confirmed, although the data is `violated`.

## Reproducing experiments

```bash
uv run failure-lab list                                              # all scenarios
uv run failure-lab compare schema-drift --drift changed-meaning      # one case, every relevant strategy
uv run failure-lab evaluate                                          # the main matrix, a few minutes
uv run failure-lab history
uv run failure-lab inspect <run_id>
```

Each run keeps its configuration, input hashes, journal, database and verdict in a directory of its own, under
`artifacts/runs/`. The same configuration always gives the same `experiment_id` and the same tables. All commands,
options and exit codes are in [the command line reference](docs/cli.md).

## With Dagster

```bash
uv sync --locked --extra dagster
DAGSTER_HOME=$PWD/dagster_home uv run --extra dagster dagster dev
```

![A Dagster run whose step is killed three times](docs/images/dagster-retries-exhausted.jpg)

Here an injected fault kills Dagster's own step process, and Dagster's own retries bring it back. Dagster runs
and retries the pipeline. The lab judges what the retries achieved. This part is optional: everything else in
this README works without it. See [orchestration](docs/orchestration.md).

## Failure Lab Explorer

```bash
uv run failure-lab report    # from your own runs
uv run failure-lab demo      # runs every incident first
```

Both write a static site, and print the address of its first page. It needs no server and no network.

| | |
|---|---|
| ![Overview](docs/images/explorer-overview-dark.png) | ![Timeline](docs/images/explorer-timeline-dark.png) |
| ![Detection](docs/images/explorer-detection-light.png) | ![Data state](docs/images/explorer-data-light.png) |

The captures show the site that `demo` generates, which is also [published here](https://fernandogt3.github.io/data-engineering-failure-lab/). See [how to read it](docs/explorer.md).

## Tests and validation

```bash
uv run --extra dagster pytest
uv run ruff check .
```

Tests that exercise a strategy run the real pipeline, dbt included. Many kill and restart real processes, so the
suite takes a few minutes. The tests of the Explorer open its pages in headless Chrome and compare them with the
raw artifacts. Without Chrome they are skipped, and without `--extra dagster` so are the orchestration tests.

## Limitations

- One writer per run, on one machine. The results say nothing about distributed systems or exactly-once delivery.
- The resilient strategy withstood most of the cases tested here. That is not a general guarantee.
- None of the checks implemented here detects an undeclared change of meaning when it arrives.
- Atomic publication works because data and checkpoint share one database.
- Durations are single measurements, not benchmarks and not recovery objectives.
- Verified on Linux with Python 3.12 only, from a source checkout.

The [full list](docs/limitations.md) is longer.

## Roadmap

[The details](docs/roadmap.md) say what each part should answer.

- **Streaming and CDC lab:** started, with F07 to F11. Next are schema evolution, rebalancing and lag
- **Lakehouse Reliability Lab:** not started. Apache Iceberg, snapshots, schema and partition evolution, failed writes

## Documentation

[Incidents](docs/incidents/README.md) ·
[Evaluation](docs/evaluation.md) ·
[Method, and how to add an incident](docs/experiments.md) ·
[Command line](docs/cli.md) ·
[Explorer](docs/explorer.md) ·
[Recovery guide](docs/recovery.md) ·
[Architecture](docs/architecture.md) ·
[Orchestration](docs/orchestration.md) ·
[Concurrency](docs/concurrency.md) ·
[Observability](docs/observability.md) ·
[Limitations](docs/limitations.md)

## License and contributing

Copyright 2026 FernandoGT3. Licensed under the [Apache License 2.0](LICENSE).
[CONTRIBUTING.md](CONTRIBUTING.md) explains how to take part.

No third-party code is copied into this repository. Dependencies are installed by you, and
[keep their own licenses](docs/dependencies.md). The Dagster captures show the user interface of Dagster, which
belongs to its authors. All data is synthetic.
