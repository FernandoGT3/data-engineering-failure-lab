# Data Engineering Failure Lab

A reproducible laboratory for data pipeline incidents. It injects a known fault into a local pipeline, lets the
pipeline finish, and compares the resulting tables row by row with a ground truth that was computed
independently.

The question is not "did the job succeed?" but **"is the data right?"**.

![The same crash and restart, with two strategies](docs/images/explorer-compare-light.png)

Two pipelines were killed at the same moment, restarted, and finished successfully. One of them lost ten events,
and reports 2,299.83 in revenue instead of 3,212.60.

## Why

Many data incidents do not look like failures. A producer resends a file, a field changes its unit, a restart
skips a batch. Nothing raises an error, and the numbers are wrong from then on. This lab makes such incidents
repeatable, so that prevention, detection and recovery can be tested instead of assumed.

It is an experimental lab, not infrastructure validated in production. It is no alternative to dbt, Dagster or an
observability tool either: it uses existing tools as components of an experiment.

## Incidents

| Incident | Scenario | What it shows |
|---|---|---|
| [F01](docs/incidents/F01-duplicate-batch.md) | `duplicate-batch` | A resent batch is counted twice |
| [F02](docs/incidents/F02-late-events.md) | `late-events` | Old events overwrite newer ones |
| [F03](docs/incidents/F03-partial-delivery.md) | `partial-delivery` | An incomplete file is taken for a complete one |
| [F03](docs/incidents/F03-partial-delivery.md#a-batch-that-never-arrives) | `missing-delivery` | A batch never arrives, and nobody notices |
| [F04](docs/incidents/F04-partial-write.md) | `partial-write` | A restart after a crash loses data and reports success |
| [F05](docs/incidents/F05-schema-drift.md) | `schema-drift` | A field changes, and becomes a wrong number |
| [F06](docs/incidents/F06-wrong-update-key.md) | `wrong-update-key` | Correct rows are merged into the wrong place |

Each is run with up to three strategies on the same data: `baseline` and `arrival-order` are controls that do
what many pipelines do, and `resilient` is the design under test.

## Quickstart

You need [uv](https://docs.astral.sh/uv/getting-started/installation/). It installs the locked dependencies, and
Python 3.12 if it is missing. After that, everything runs locally and offline. No account is needed.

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

To see it in the browser, build the Explorer from your runs, and open the page whose address it prints:

```bash
uv run failure-lab report
```

`uv run failure-lab demo` runs every incident first. That takes a few minutes.

## Failure Lab Explorer

A static site, generated from the evidence of past runs. It needs no server and no network.

| | |
|---|---|
| ![Overview](docs/images/explorer-overview-dark.png) | ![Timeline](docs/images/explorer-timeline-dark.png) |
| ![Detection](docs/images/explorer-detection-light.png) | ![Data state](docs/images/explorer-data-light.png) |

These are captures of the site that `failure-lab demo` generates. See [how to read it](docs/explorer.md).

## Results

`failure-lab evaluate` runs 60 experiments: every variant of every incident, with every relevant strategy. With
the default data (seed 42), all of them end as [hypothesised beforehand](docs/evaluation.md).

- **Finishing says little.** In 17 of the 60, consumers were shown wrong data, or ended up with it, while the
  pipeline reported success and raised no alert.
- **Recovery can be what does the damage.** Right after a crash, the data was old but correct. The restart
  [made it wrong](docs/incidents/F04-partial-write.md#learnings).
- **Each kind of test sees something else.** Unit tests, constraints and reconciliations
  [noticed different incidents](docs/incidents/F06-wrong-update-key.md#results), and some were noticed by none.
- **The resilient strategy is not immune.** If a producer changes the meaning of a field and does not say so,
  [it ends up wrong too](docs/incidents/F05-schema-drift.md#learnings).
- **Hypotheses can fail.** With seed 255, the damage of F06 repairs itself before anybody looks. The lab reports
  that hypothesis as refuted.

## With Dagster

```bash
uv sync --locked --extra dagster
DAGSTER_HOME=$PWD/dagster_home uv run --extra dagster dagster dev
```

![A Dagster run whose step is killed three times](docs/images/dagster-retries-exhausted.jpg)

Here an injected fault kills Dagster's own step process, and Dagster's own retries bring it back. Dagster runs
and retries the pipeline. The lab judges what the retries achieved. This part is optional: everything else in
this README works without it. See [orchestration](docs/orchestration.md).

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

```bash
uv run failure-lab history
uv run failure-lab inspect <run_id>
uv run failure-lab resume <run_id>
```

`run` executes one strategy, `compare` every strategy relevant to the scenario, and `evaluate` every
variant of every incident ([how to read the result](docs/evaluation.md)). The commands `history`,
`inspect`, `metrics`, `trace` and `prune` work on [past runs](docs/observability.md), and `report` and `demo`
build [the Explorer](docs/explorer.md) from them. `resume` continues
a run that was interrupted. `start` and `clock` create and drive a run that
[waits for a supervisor](docs/orchestration.md#deliveries-that-do-not-come).

| Option | Applies to | Meaning |
|---|---|---|
| `--source generated` (default) | all | Synthetic data from `--seed` (42), `--orders` (20) and `--batches` (5) |
| `--source fixture` | all | The eight hand-written events in `fixtures/orders_small/` |
| `--artifacts-dir PATH` | all | Where runs are saved (default: `artifacts/`) |
| `--replay-batch N` | `duplicate-batch` | Which batch is delivered twice |
| `--late-batch N` | `late-events` | Which batch arrives last |
| `--damage KIND`, `--damage-batch N` | `partial-delivery` | What goes wrong in transit, and to which batch |
| `--fail-point POINT`, `--fail-delivery N`, `--fail-mode MODE`, `--fail-times N` | `partial-write` | Where, when, how and how often the pipeline stops |
| `--missing-batch N`, `--arrival WHEN` | `missing-delivery` | Which batch does not come, and whether it ever does |
| `--drift KIND`, `--drift-batch N` | `schema-drift` | What the producer changes, and from which batch |
| `--update-key KEY`, `--regression-from N` | `wrong-update-key` | Which key replaces `order_id`, and from which delivery |
| `--jobs N` | `evaluate`, `demo` | Experiments at a time (default: 4) |

`N` defaults to the middle batch.

| Exit code | `run` | `compare`, `evaluate` |
|---|---|---|
| 0 | State is correct | Every strategy behaved as hypothesised |
| 1 | Pipeline failed to execute | A pipeline failed, and no hypothesis said so |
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
- `expected_deliveries.json`: the calendar the producer announced
- `config.json`, `progress.json`: what is needed to continue the run in another process
- `run.lock`, `attempt-N.log`: coordination and output of the separate processes

`run` and `resume` return 1 if another process is using the run.

`run_id` identifies an execution. `experiment_id` identifies its configuration and inputs, so
repetitions of the same experiment share it.

## How it works

```mermaid
flowchart LR
    G[Generator or fixture] --> T[Transit<br/>F01 F02 F03 F05] --> L[Landing<br/>data and manifest] --> C{Contract<br/>and schema}
    C -->|accepted| B[Bronze] --> W[Silver and Gold<br/>dbt models and tests] -->|one transaction| P[Published]
    C -->|refused| E[Kept as evidence]
    G --> O[Oracle<br/>plain Python]
    P --> V[Validation]
    O --> V
    V --> R[result.json] --> X[Explorer]
```

This is the resilient strategy. The controls have no contract, no tests and no published layer. F04
stops the process between any two of these steps, and F06 changes how dbt writes a table.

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
  experiment.py    configuration, identity and what follows from them
  expectations.py  calendar of expected deliveries
  faults.py        faults in what is delivered (F01, F02, F03, F05)
  interruption.py  faults in the process (F04)
  regression.py    faults in the configuration of a model (F06)
  contract.py      producer manifest and its verification
  schemas.py       versions of the event schema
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
  locking.py       one writer per run
  live.py          runs driven by a simulated clock
  history.py       questions about past runs
  telemetry.py     metrics and traces
  retention.py     freeing disk space
  catalog.py       what each incident is about, in words
  report.py        data for the Explorer, from the evidence of past runs
  demo.py          a set of runs that shows everything
  explorer/        HTML, CSS and JavaScript of the Explorer
  cli.py           command line interface
  orchestration.py Dagster definitions (optional)
dagster_home/      configuration of the local Dagster instance
dbt_project/
  models/          Silver and Gold: baseline/, arrival_order/, resilient/
  tests/generic/   dbt tests written for this domain
fixtures/         hand-written events and expected results
tests/
docs/
```

## Documentation

| | |
|---|---|
| [Incident catalogue](docs/incidents/README.md) | Hypotheses, results and learnings of each incident |
| [Evaluation](docs/evaluation.md) | All results by the same criteria, and what dbt tests can see |
| [Experiments](docs/experiments.md) | The method, and how to add an incident |
| [Recovery guide](docs/recovery.md) | What to do when a run does not publish |
| [Explorer](docs/explorer.md) | How to build and read it |
| [Architecture](docs/architecture.md) | Domain rules, consistency model and design decisions |
| [Orchestration](docs/orchestration.md), [concurrency](docs/concurrency.md), [observability](docs/observability.md) | Dagster, locks, history, metrics and traces |
| [Known limitations](docs/limitations.md) | What the results do not say |

## Tests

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
- Atomic publication works because data and checkpoint share one database.
- Durations are single measurements, not benchmarks and not recovery objectives.
- Verified on Linux with Python 3.12 only, from a source checkout.

The [full list](docs/limitations.md) is longer.

## Roadmap

Nothing in this section is implemented.

1. Checks on the distribution of values, against undeclared changes of meaning
2. A workflow to resolve quarantined events
3. Incidents of streaming, change data capture and table formats

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## Dependencies and license

| Dependency | License |
|---|---|
| dbt Core, dbt-duckdb | Apache-2.0 |
| Dagster, Dagster webserver (optional) | Apache-2.0 |
| DuckDB | MIT |
| pytest, pytest-xdist, Ruff (development) | MIT |
| opentelemetry-proto (development) | Apache-2.0 |

Exact versions are in `uv.lock`. The Explorer uses no third-party code. All data is synthetic.

This project has no license yet, so no permission to reuse it is granted for now.
