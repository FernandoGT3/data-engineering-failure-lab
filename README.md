# Data Engineering Failure Lab

**A reproducible laboratory for studying failures, silent corruption, consistency, detection, and recovery in batch,
streaming and lakehouse data pipelines.**

It breaks small local pipelines on purpose, lets them recover, and compares every resulting table, row by row, with
a ground truth that was computed independently. The question is not "did the job succeed?" but
**"is the data right?"**.

Many data incidents do not look like failures. A producer resends a file, a field changes its unit, a consumer confirms
what it has not written yet. Nothing raises an error, and the numbers are wrong from then on. The lab makes such
incidents repeatable, so that prevention, detection and recovery can be tested instead of assumed.

**[Open the demo](https://fernandogt3.github.io/data-engineering-failure-lab/)**: 570 recorded runs of the three labs,
in the browser, with nothing to install.

| Laboratory | Built with | Incidents | Main matrix |
|---|---|---|---:|
| **Batch** | DuckDB and dbt, on Parquet files | F01 to F06 | 60 experiments |
| **Streaming**, optional and experimental | PostgreSQL, Debezium, Kafka and DuckDB | F07 to F11 | 92 experiments |
| **[Lakehouse](docs/lakehouse.md)**, optional and experimental | Apache Iceberg with PyIceberg, PostgreSQL and DuckDB | F15 to F19 | 98 experiments, and [316 trials](docs/lakehouse.md#going-back-cleaning-up-giving-up) of six more questions |

It is an experiment, not a product or a reliability platform: it has never processed production data, and does not claim
to make a pipeline reliable.

## What it looks like

![The three laboratories, with their populations side by side](docs/images/explorer-overview-light.png)

Each row asks other questions, so nothing is added up. All captures show real runs, on synthetic data.

![The same crash and restart, with two strategies](docs/images/explorer-compare-light.png)

Two pipelines were killed at the same moment, restarted, and finished successfully. One of them lost ten events,
and reports 2,299.83 in revenue instead of 3,212.60.

![Outcomes of the streaming experiments, by case and strategy](docs/images/explorer-streaming.png)

Here every consumer read its log to the end. `≠` means that it reported success and left wrong data, and `!` that it
said it could not prove its result.

![Outcomes of the interrupted commits, by case and strategy](docs/images/explorer-lakehouse-matrix.png)

Writers of an Iceberg table were killed at each step of a commit. Whether the next one does the operation again depends on
what it asks: a note beside the table, the files, the rows, or the snapshot.

![The history of an Iceberg table that went back](docs/images/explorer-lineage.png)

This table was taken back to before a wrong operation. Each column is a commit, and hollow snapshots are not part of its
history any more. Four other strategies published the wrong operation again, or never published the good ones after it.

## What the experiments show

### Batch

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
- **The strategy under test fails, too.** It ends up wrong in 2 of 28 cases: a batch that never arrives, and a field
  whose [meaning changes without a word](docs/incidents/F05-schema-drift.md#learnings). In the second one an alert came,
  but [only after consumers had read wrong data](docs/incidents/F05-schema-drift.md#the-alert-that-was-missing).
- **Hypotheses can fail.** In an additional case with other data (seed 255), the damage of F06 repairs itself
  before anybody looks. The lab reports that hypothesis as refuted.

### Streaming

`failure-lab streaming evaluate` runs 92 experiments: 16 cases with up to 8 strategies, on real services. **In all of
them the lag was 0 at the end.**

| Final state | Experiments |
|---|---:|
| Correct | 61 |
| **Wrong, while the consumer reported success** | **26** |
| Not proven: the consumer stopped and said so | 5 |

89 hypotheses held and 3 were refuted. The two matrices ask different questions, so their numbers are not added up.

- **Zero lag means that everything was read.** It says nothing about what was written.
  [A crash at the wrong moment](docs/incidents/F07-offset-commit.md#results) lost 10 changes, or applied them twice, and
  the lag was 0 both times.
- **Confirming an offset and storing an effect are two commits.** What joins them is keeping the position in the sink.
  That still does not help when [Debezium sends a change again](docs/incidents/F08-cdc-replay.md#results) at a new
  offset.
- **Complete is not the same as ordered.** Publishing only whole transactions still showed [states that the source never
  had](docs/incidents/F09-source-transactions.md#results), in 14 of 30 looks. Only the order of the commits prevented
  that, and it made readers wait.
- **Deletes need a memory.** A repeated tombstone [deleted 37 living rows](docs/incidents/F10-deletes.md#results), and a
  sink that forgets deleted rows counts their past again.
- **A snapshot does not say what is gone.** After a second one, four of six strategies reported
  [about 7,500 too much revenue](docs/incidents/F11-snapshot.md#results). A comparison with the source found it, and no
  consumer did.
- **The strategies under test have limits, too.** `resilient` is wrong after a second snapshot. `complete` was expected
  to handle snapshots, and could not: these are the three refuted hypotheses. `ordered` stops for good if a record is
  missing.

### Lakehouse

`failure-lab lakehouse evaluate` runs 98 experiments with writers that are killed or meet each other, on real Apache
Iceberg tables. **No confirmed commit was lost, and no reader saw half a commit. 28 runs reported success and left a
wrong table all the same.** The 316 trials ask what happens to a table afterwards. 304 of the 315 hypotheses about them
held, 11 were refuted, and one trial had none.

- **An atomic commit does not say whose it was.** After a lost reply, a writer has to find out whether its operation took
  place. A note beside the table [lost it or did it twice](docs/incidents/F15-interrupted-commit.md).
- **The strategy that was never wrong was wrong later.** `conditional` survived all 19 cases of the main matrix. After a
  [rollback](docs/incidents/F17-rollback-time-travel.md) or an [expiry of
  snapshots](docs/incidents/F19-orphan-files-expiration.md#what-is-forgotten), it published operations again, without an
  error: the snapshots were what it remembered them by.
- **A file that nobody refers to may be needed.** A cleaning deleted the files of a writer that hung. The writer was then
  [told that it had succeeded](docs/incidents/F19-orphan-files-expiration.md#which-files-may-go), and the table could not
  be opened any more.
- **Every type is right, and the values are not.** An old application [erased a column that it did not
  know](docs/incidents/F18-schema-partition-evolution.md#an-old-application-goes-on), and the library [gave six orders the
  value of another column](docs/incidents/F18-schema-partition-evolution.md#the-partitions-change). Both commits were
  accepted.
- **Some strategies only know that they do not know.** Those that notice that a table has forgotten
  [stop and say so](docs/lakehouse.md#the-memory-of-a-table). They do not find out what had happened.
- **Two readers that agree have read the same table.** In 89 of the 398 experiments about which [both
  readers](docs/lakehouse.md#a-second-reader-of-the-metadata) agree, the table is wrong.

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

Streaming and change data capture, [optional and experimental](docs/streaming.md):

| Incident | Scenario | What it shows |
|---|---|---|
| [F07](docs/incidents/F07-offset-commit.md) Consumer crash | `consumer-crash` | Zero lag, and records that were lost or counted twice |
| [F08](docs/incidents/F08-cdc-replay.md) CDC replay | `cdc-replay` | A repeated change at a new offset looks like news |
| [F09](docs/incidents/F09-source-transactions.md) Source transactions | `source-transactions` | Readers see states that the source never had |
| [F10](docs/incidents/F10-deletes.md) Deletes and tombstones | `deletes` | An old tombstone deletes a living row |
| [F11](docs/incidents/F11-snapshot.md) Snapshot | `snapshot` | A second snapshot does not say which rows are gone |

Lakehouse, [optional and experimental](docs/lakehouse.md):

| Incident | Scenario | What it shows |
|---|---|---|
| [F15](docs/incidents/F15-interrupted-commit.md) Interrupted commit | `interrupted-commit` | All files are written, and the operation never took place |
| [F16](docs/incidents/F16-concurrent-writers.md) Concurrent writers | `concurrent-writers` | No commit is lost, and a decision is wrong all the same |
| [F17](docs/incidents/F17-rollback-time-travel.md) Rollback and time travel | `trial F17` | The table goes back, and the wrong operation is published again |
| [F18](docs/incidents/F18-schema-partition-evolution.md) Schema and partition evolution | `trial F18` | Every commit is accepted, and values land under a name that means something else |
| [F19](docs/incidents/F19-orphan-files-expiration.md) Orphan files and expiration | `trial F19` | A cleaning deletes files that nobody refers to, and a later commit breaks the table |

## Architecture

### Batch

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

### Streaming

```mermaid
flowchart LR
    A[Store<br/>writes transactions] --> P[(PostgreSQL)] --> D[Debezium<br/>F08 F11] --> K[Kafka<br/>F08 F09 F10] --> C[Consumer<br/>F07] --> S[(DuckDB sink)]
    A -.->|what it meant to do| R[Reference<br/>plain Python]
    S --> V[Validation]
    R -.-> V
    P -->|same position of the log| X[Reconciliation]
    S --> X
```

The services are real, run in Docker, and are killed for real. The incidents are at the component where the fault is
injected or arises. The reference judges the result, and no consumer can load it. The reconciliation is something that a
production system could do as well. [More about the design](docs/streaming.md).

### Lakehouse

```mermaid
flowchart LR
    W[Writers<br/>F15 F16] --> F[Data files, manifests<br/>F19] --> M[New version of the metadata<br/>F17 F18] -->|one conditional update| C[(Catalog<br/>PostgreSQL)]
    C --> R[Readers<br/>PyIceberg, DuckDB<br/>and a second reader] --> V[Validation]
    W -.->|what each operation meant| O[Reference<br/>plain Python]
    O -.-> V
```

Writers are real processes, and are killed or stopped at any of these steps. Until the last one, nothing has happened
for any reader. [More about the design](docs/lakehouse.md#architecture).

## Strategies compared

Batch:

| Strategy | Role | What it does |
|---|---|---|
| `baseline` | Control | Appends what arrives, and rebuilds the orders every time |
| `arrival-order` | Control | Incremental upsert: the last delivery to mention an order wins |
| `resilient` | Under test | Checks a contract, recomputes affected orders from their history, tests the result, publishes in one transaction, and reports events that contradict each other |

The controls do what many pipelines do. They are not meant to be bad on purpose, and in some incidents they win.

Streaming, where each strategy adds one idea to the one before it:

| Strategy | What it does | Wrong or incomplete after |
|---|---|---|
| `commit-first` | Confirms the offset, then writes | Crashes, replays, second snapshots, lost records |
| `persist-first` | Writes, then confirms the offset | The same, after other crashes |
| `checkpoint` | Stores effects and position in one transaction | Changes sent again, second snapshots, lost records |
| `resilient` | Recognizes a change by its position in the source | Second snapshots, lost records |
| `complete` | Publishes only whole source transactions | Snapshots and lost records, and says so |
| `ordered` | In the order of their commits | Lost records, and says so |

`resilient` is a different design in both of them. Two variants for deletes are described in
[F10](docs/incidents/F10-deletes.md#injection). The lakehouse lab has [nine strategies for
writing](docs/lakehouse.md#writing), and others for each question of its trials.

## Technologies

Python 3.12, [DuckDB](https://duckdb.org) and [dbt Core](https://www.getdbt.com) with dbt-duckdb, on Parquet files.
[Dagster](https://dagster.io) is optional, and so are [PostgreSQL](https://www.postgresql.org),
[Debezium](https://debezium.io) and [Apache Kafka](https://kafka.apache.org), in Docker, and [Apache
Iceberg](https://iceberg.apache.org) with [PyIceberg](https://py.iceberg.apache.org). The Explorer is plain HTML, CSS
and JavaScript. Tests run with pytest and headless Chrome. [uv](https://docs.astral.sh/uv/) installs exact versions from
a lock file.

## Quickstart: batch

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

## Quickstart: streaming

You also need Docker Engine 25 with Compose 2.20.2 or later, about 1 GB of disk for three images, and 2 GB of free
memory. The first `up` [builds one of the images](docs/streaming.md#the-image-of-kafka-connect).

```bash
uv sync --locked --extra streaming
uv run --extra streaming failure-lab streaming up
uv run --extra streaming failure-lab streaming compare consumer-crash
uv run --extra streaming failure-lab streaming evaluate    # all 92 experiments, about three minutes
uv run failure-lab report                                  # look at them in the Explorer
uv run --extra streaming failure-lab streaming down
```

The services listen on `127.0.0.1` only, with a generated password. `down` removes these containers and no others.

## Quickstart: lakehouse

Without Docker, the catalog is a file:

```bash
uv sync --locked --extra lakehouse
uv run --extra lakehouse failure-lab lakehouse compare interrupted-commit --catalog sqlite
uv run failure-lab report
```

[With PostgreSQL](docs/lakehouse.md#run-it), which is what the documented results come from, `lakehouse evaluate` runs the
98 experiments in about three minutes, and `lakehouse trial all` the trials in about six.

## Reproducing experiments

The same method applies to all labs: a hypothesis is committed before the first run, the fault is injected and shown to
have taken place, and the result is compared with a reference that the pipeline never sees. A refuted hypothesis [stays
in the report](docs/experiments.md).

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
uv run failure-lab report    # from your own runs, of all labs
uv run failure-lab demo      # runs every batch incident first
```

Both write a static site, and print the address of its first page. It needs no server and no network.

| | |
|---|---|
| ![Overview](docs/images/explorer-overview-dark.png) | ![Timeline](docs/images/explorer-timeline-dark.png) |
| ![Detection](docs/images/explorer-detection-light.png) | ![Data state](docs/images/explorer-data-light.png) |
| ![Lakehouse outcomes](docs/images/explorer-lakehouse-outcomes.png) | ![A change of partitions](docs/images/explorer-evolution.png) |

The captures show the site that `demo` generates, which is also [published
here](https://fernandogt3.github.io/data-engineering-failure-lab/). See [how to read it](docs/explorer.md).

## Tests and validation

```bash
uv run --extra dagster pytest
uv run ruff check .
```

Tests that exercise a strategy run the real pipeline, dbt included. Many kill and restart real processes, so the suite
takes a few minutes. The live tests of the streaming and lakehouse labs need their services and are
[skipped](docs/streaming.md#tests) [without them](docs/lakehouse.md#tests). CI runs everything, both matrices included.
The tests of the Explorer open its pages in headless Chrome and compare them with the raw artifacts. Without Chrome they
are skipped, and without `--extra dagster` so are the orchestration tests.

## Limitations

- One machine. Batch has one writer per run. Streaming has one broker, one consumer for each run, and small logs.
- The lakehouse lab knows one library, PyIceberg 0.12, one table and a local directory. Nothing is claimed about [other
  engines, object storage or REST catalogs](docs/lakehouse.md#limitations).
- **Exactly-once processing from end to end is not claimed,** for any strategy.
- The strategies under test withstood most of the cases tested here. That is not a general guarantee.
- What `ordered` guarantees [has conditions](docs/incidents/F09-source-transactions.md#what-is-guaranteed-and-by-what).
  Commits at almost the same time were not tested.
- The identity of a change is valid in one PostgreSQL cluster. After a restore, [it can hide real
  changes](docs/incidents/F08-cdc-replay.md#a-source-that-was-made-again).
- None of the checks implemented here detects an undeclared change of meaning when it arrives.
- Atomic publication works because data and position share one database.
- A pinned image or package can still be [deleted by whoever hosts it](docs/limitations.md#streaming). For version 0.2.0
  that has happened.
- Durations are single measurements, not benchmarks and not recovery objectives.
- Verified on Linux with Python 3.12 only, from a source checkout.

The [full list](docs/limitations.md) is longer.

## Roadmap

[The details](docs/roadmap.md) say what each part should answer.

- **Streaming and CDC lab:** the first part, F07 to F11, is complete. Open are schema evolution (F12), rebalancing
  (F13), and lag and backpressure (F14)
- **Lakehouse Reliability Lab:** [the first part](docs/lakehouse.md), F15 to F19, is complete. Open are several tables in
  one commit, object storage, other catalogs and other engines. Smaller pieces are in the [backlog](docs/backlog.md)

## Documentation

[Incidents](docs/incidents/README.md) ·
[Evaluation](docs/evaluation.md) ·
[Streaming](docs/streaming.md) ·
[Lakehouse](docs/lakehouse.md) ·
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
