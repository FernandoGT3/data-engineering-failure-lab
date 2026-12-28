# Data Engineering Failure Lab

A small, reproducible laboratory for data pipeline incidents. It injects a known fault into a
local pipeline, lets the pipeline finish, and then checks the materialized tables row by row
against a ground truth that was computed independently.

The question it asks is not "did the job succeed?" but "is the data right?".

**Status:** phase 1. One healthy scenario and one incident (F01, duplicate batch replay) are
implemented.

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
uv run failure-lab compare duplicate-batch
```

```
                           ground truth      baseline     resilient
order_events rows                    49            59            49
orders rows                          20            24            20
daily_revenue rows                    5             5             5
quarantined_events rows               0             0             0
paid revenue                    3212.60       4125.37       3212.60
execution                                   succeeded     succeeded
integrity                                    violated    conformant
hypothesis                                   violated    conformant
```

Both pipelines executed successfully. Only one of them is right.

## Running experiments

```bash
uv run failure-lab list
uv run failure-lab run healthy
uv run failure-lab run duplicate-batch --strategy baseline
uv run failure-lab run duplicate-batch --strategy resilient
uv run failure-lab compare duplicate-batch
```

| Option | Meaning |
|---|---|
| `--source generated` (default) | Synthetic data from `--seed` (42), `--orders` (20) and `--batches` (5) |
| `--source fixture` | The eight hand-written events in `fixtures/orders_small/` |
| `--replay-batch N` | Which batch is delivered twice (default: the middle one) |
| `--artifacts-dir PATH` | Where runs are saved (default: `artifacts/`) |

| Exit code | `run` | `compare` |
|---|---|---|
| 0 | State is correct | Every strategy behaved as hypothesised |
| 1 | Pipeline failed to execute | A pipeline failed to execute |
| 2 | Invalid usage | Invalid usage |
| 3 | Pipeline executed, state is wrong | A hypothesis was refuted |

Every run gets its own directory, `artifacts/runs/<run_id>/`, which is never reused:

- `result.json`: configuration, seed, input hashes, versions, duration, statuses, divergence
  counts and the first 50 divergences in full
- `expected_state.json` and `observed_state.json`: the two states that were compared
- `lab.duckdb`: the database, with Bronze, Silver and Gold, open to any query
- `landing/`: the Parquet files as delivered
- `dbt/`: compiled SQL and logs

`run_id` identifies an execution. `experiment_id` identifies its configuration and inputs, so
repetitions of the same experiment share it.

## How it works

```mermaid
flowchart LR
    G[Generator or fixture] --> F[Fault injection] --> L[Landing<br/>Parquet] --> B[Bronze] --> S[Silver] --> A[Gold]
    G --> O[Oracle<br/>plain Python]
    A --> V[Validation]
    S --> V
    O --> V
    V --> R[result.json]
```

The oracle reads the source events *before* the fault is injected and shares no code with the dbt
models. See [docs/architecture.md](docs/architecture.md) for the domain rules and design decisions,
and [docs/incidents/F01-duplicate-batch.md](docs/incidents/F01-duplicate-batch.md) for the incident.

## Project structure

```
src/failure_lab/
  domain.py       events, batches, deliveries
  generator.py    seeded synthetic data
  fixtures.py     loader for the hand-written dataset
  scenarios.py    scenario catalogue and hypotheses
  faults.py       fault injection
  ingestion.py    landing files and Bronze
  transform.py    dbt invocation
  oracle.py       independent ground truth
  validation.py   state comparison
  runner.py       experiment execution and records
  cli.py          command line interface
dbt_project/      Silver and Gold models: baseline/ and resilient/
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

## Limitations

- One process, one local database, one delivery at a time. The results say nothing about
  concurrent writers, distributed systems or exactly-once delivery.
- The resilient strategy is idempotent for redelivered events in the situations tested here. It is
  not a general guarantee.
- A crash between loading Bronze and finishing dbt is not handled. Partial writes are a separate
  incident, not covered yet.
- Quarantined events have no resolution workflow. They stay quarantined.
- `resilient_quarantined_events` scans the full event history on every delivery. This is fine at
  laboratory scale and would need work at a larger one.
- Durations are recorded for reference. They are single measurements, not benchmarks.
- The lab runs from a source checkout, not from an installed wheel.
- Verified on Linux with Python 3.12 only.

## Roadmap

Nothing in this section is implemented.

1. More incidents: late events, partial file delivery, failure after a partial write
2. Orchestration, metrics and experiment history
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
