# Data Engineering Failure Lab

A small, reproducible laboratory for data pipeline incidents. It injects a known fault into a
local pipeline, lets the pipeline finish, and then checks the materialized tables row by row
against a ground truth that was computed independently.

The question it asks is not "did the job succeed?" but "is the data right?".

**Status:** phase 2. A healthy scenario and four incidents are implemented:

| Incident | Scenario | What it shows |
|---|---|---|
| [F01](docs/incidents/F01-duplicate-batch.md) | `duplicate-batch` | A resent batch is counted twice |
| [F02](docs/incidents/F02-late-events.md) | `late-events` | Old events overwrite newer ones |
| [F03](docs/incidents/F03-partial-delivery.md) | `partial-delivery` | An incomplete file is taken for a complete one |
| [F04](docs/incidents/F04-partial-write.md) | `partial-write` | A restart after a crash loses data and reports success |

## Why

Many data incidents do not look like failures. A producer resends a file, the pipeline processes
it without an error, and revenue is wrong from then on. This lab makes such incidents repeatable,
so that a prevention or recovery strategy can be tested instead of assumed.

It is not an alternative to dbt, Dagster, Airflow or an observability tool. It uses existing tools
as components of an experiment.

## Quickstart

You need [uv](https://docs.astral.sh/uv/getting-started/installation/). It installs the locked
dependencies, and Python 3.12 if it is missing. After that, everything runs locally and offline.

```bash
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
hypothesis                                       violated      conformant
containment                                       exposed       contained
recovery                                           failed       succeeded
```

Both pipelines recovered and finished successfully. Only one of them has the right data.

## Running experiments

```bash
uv run failure-lab list
uv run failure-lab run healthy
uv run failure-lab run duplicate-batch --strategy baseline
uv run failure-lab compare late-events
uv run failure-lab compare partial-delivery --damage altered
uv run failure-lab compare partial-write --fail-point after-silver
uv run failure-lab evaluate
```

`run` executes one strategy, `compare` every strategy relevant to the scenario, and `evaluate` every
variant of every incident ([how to read the result](docs/evaluation.md)).

| Option | Applies to | Meaning |
|---|---|---|
| `--source generated` (default) | all | Synthetic data from `--seed` (42), `--orders` (20) and `--batches` (5) |
| `--source fixture` | all | The eight hand-written events in `fixtures/orders_small/` |
| `--artifacts-dir PATH` | all | Where runs are saved (default: `artifacts/`) |
| `--replay-batch N` | `duplicate-batch` | Which batch is delivered twice |
| `--late-batch N` | `late-events` | Which batch arrives last |
| `--damage KIND`, `--damage-batch N` | `partial-delivery` | What goes wrong in transit, and to which batch |
| `--fail-point POINT`, `--fail-delivery N`, `--fail-mode MODE` | `partial-write` | Where, when and how the pipeline stops |
| `--jobs N` | `evaluate` | Experiments at a time (default: 4) |

`N` defaults to the middle batch.

| Exit code | `run` | `compare`, `evaluate` |
|---|---|---|
| 0 | State is correct | Every strategy behaved as hypothesised |
| 1 | Pipeline failed to execute | A pipeline failed to execute |
| 2 | Invalid usage | Invalid usage |
| 3 | Pipeline executed, state is wrong | A hypothesis was refuted |

Every run gets its own directory, `artifacts/runs/<run_id>/`, which is never reused:

- `result.json`: configuration, seed, input hashes, versions, attempts, observations, statuses,
  metrics, divergence counts and the first 50 divergences in full
- `journal.jsonl`: every step of every attempt, written as it happened
- `expected_state.json` and `observed_state.json`: the two states that were compared
- `lab.duckdb`: the database, with every layer, open to any query
- `landing/`: the files and manifests as delivered
- `dbt/`: compiled SQL and logs
- `config.json`, `attempt-N.log`: input and output of the separate processes

`run_id` identifies an execution. `experiment_id` identifies its configuration and inputs, so
repetitions of the same experiment share it.

## How it works

```mermaid
flowchart LR
    G[Generator or fixture] --> T[Transit<br/>F01 F02 F03] --> L[Landing<br/>data and manifest] --> C{Contract}
    C -->|accepted| B[Bronze] --> W[Silver and Gold<br/>dbt models and tests] -->|one transaction| P[Published]
    C -->|refused| E[Kept as evidence]
    G --> O[Oracle<br/>plain Python]
    P --> V[Validation]
    O --> V
    V --> R[result.json]
```

This is the resilient strategy. The controls have no contract, no tests and no published layer. F04
stops the process between any two of these steps.

The oracle reads the source events *before* the fault is injected and shares no code with the dbt
models. See [docs/architecture.md](docs/architecture.md) for the domain rules and design decisions,
and [docs/evaluation.md](docs/evaluation.md) for what each incident teaches, including which ones dbt
tests can detect.

## Project structure

```
src/failure_lab/
  domain.py        events, batches, deliveries
  generator.py     seeded synthetic data
  fixtures.py      loader for the hand-written dataset
  scenarios.py     scenario catalogue, stages and hypotheses
  faults.py        faults in what is delivered (F01, F02, F03)
  interruption.py  faults in the process (F04)
  contract.py      producer manifest and its verification
  ingestion.py     landing zone and Bronze
  transform.py     dbt invocation
  control.py       delivery status and atomic publication
  pipeline.py      how each strategy processes and resumes
  journal.py       evidence of every step
  attempt.py       attempts in their own process
  oracle.py        independent ground truth
  validation.py    state comparison
  observation.py   judgement of what consumers see at a given moment
  metrics.py       measurements and detection
  runner.py        experiment execution and records
  evaluation.py    the matrix of all incidents
  cli.py           command line interface
dbt_project/
  models/          Silver and Gold: baseline/, arrival_order/, resilient/
  tests/generic/   dbt tests written for this domain
fixtures/         hand-written events and expected results
tests/
docs/
```

## Tests

```bash
uv run pytest
uv run ruff check .
```

Tests that exercise a strategy run the real pipeline, dbt included.

The suite takes a minute or two: many tests kill and restart real processes.

## Limitations

- One process, one local database, one delivery at a time. The results say nothing about concurrent
  writers, distributed systems or exactly-once delivery.
- The resilient strategy withstood the cases tested here. That is not a general guarantee.
- Atomic publication works because data and checkpoint share one database.
- A refused batch holds back all publications until a valid copy arrives, and nothing notices a batch
  that never arrives at all.
- Quarantined events have no resolution workflow. They stay quarantined.
- Every publication copies the consumer tables, and the quarantine is recomputed from the full
  history. Both are fine at laboratory scale only.
- Durations are single measurements on one machine, not benchmarks and not recovery objectives.
- Interruptions use POSIX signals, so Windows is not supported. Verified on Linux with Python 3.12
  only.
- The lab runs from a source checkout, not from an installed wheel.

Each incident document lists its own limitations.

## Roadmap

Nothing in this section is implemented.

1. Orchestration and experiment history
2. More incidents: schema changes, wrong update keys, silent corruption
3. Visual reports
4. Streaming, change data capture and table formats

## Dependencies and license

| Dependency | License |
|---|---|
| dbt Core, dbt-duckdb | Apache-2.0 |
| DuckDB | MIT |
| pytest, pytest-xdist, Ruff (development) | MIT |

Exact versions are in `uv.lock`. All data is synthetic.

This project has no license yet, so no permission to reuse it is granted for now.
