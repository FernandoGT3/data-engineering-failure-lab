# Architecture

This page is about the batch lab, and about what all three share. The others have pages of their own:
[streaming](streaming.md#architecture) and [lakehouse](lakehouse.md#architecture).

| | Batch | Streaming | Lakehouse |
|---|---|---|---|
| What is under test | dbt models and a runner, on DuckDB | Consumers of Debezium and Kafka, with a DuckDB sink | Writers of an Iceberg table |
| Where the fault is | In a file, in the process, in a model | Between offset, sink and source | Between files, metadata and catalog |
| Services | None | PostgreSQL, Kafka, Kafka Connect, in Docker | PostgreSQL in Docker, or none with SQLite |
| The reference | Plain Python, from the events before the fault | Plain Python, from what the store meant to do | Plain Python, from what each operation meant |
| Evidence | `artifacts/runs` | `artifacts/streaming` | `artifacts/lakehouse` |
| Installed with | – | `--extra streaming` | `--extra lakehouse` |

They share the method, the comparison of states row by row, the seeds, the Explorer and the check before a publication.
They share no strategy: `resilient` is a different design in batch and in streaming. The core works without the extras,
and CI runs its tests without them.

## Domain

A fictional online store publishes **order events**. Each event is a full snapshot of one order at
the moment it changed.

| Concept | Field | Notes |
|---|---|---|
| Event identity | `event_id` | Assigned once by the source |
| Business identity | `order_id` | The order the event describes |
| Version | `sequence` | 1, 2, 3... per order, assigned by the source |
| Time of occurrence | `occurred_at` | At the source, UTC |
| Time of receipt | `received_at` | Per delivery, from a simulated clock |
| Batch | `batch_id` | Assigned by the producer; repeated when a batch is resent |
| Delivery | `delivery_seq` | Assigned by the lab; unique for each arrival |

Amounts are integer cents. `order_date` is the date the order was placed, and does not change.

### Telling three similar things apart

| Situation | `event_id` | Content | Treatment |
|---|---|---|---|
| Retransmission | Known | Identical | No effect |
| Legitimate update | New | Higher `sequence` for a known order | Applied |
| Identity conflict | Known | Different | Every version quarantined |
| Version conflict | New | `sequence` already used by another event of the order | Both events quarantined |

### Materialization rules

- The state of an order is its undisputed event with the highest `sequence`, whatever the order of
  arrival.
- A conflict has no winner. Choosing the first or the last version would be arbitrary, so all
  versions are kept as evidence, none is applied, and the order is marked `has_conflict`. Its state
  falls back to the last undisputed event. If there is none, the order stays visible with an
  unknown state and does not count towards revenue.
- Daily revenue is the sum of the amounts of orders whose current status is `paid`, by `order_date`.

The model for several processes is in [concurrency](concurrency.md), and the Dagster layer in
[orchestration](orchestration.md). The rules for late and out-of-order events are in [F02](incidents/F02-late-events.md).

## Layers

| Layer | Content | Rule |
|---|---|---|
| Outside the pipeline | Producer, transit, oracle | Faults are injected here or by stopping the process |
| Landing | One directory per delivery: `<batch>.parquet` and `manifest.json` | Kept as delivered, including refused deliveries |
| Bronze | `bronze.deliveries`, `bronze.order_events` | Append only, never deduplicated, file hash recorded |
| Silver | `order_events`, `orders` (and `event_versions`, `quarantined_events` in resilient) | The strategy under test |
| Gold | `daily_revenue` | Same macro for all strategies, so differences come from Silver |
| Published | A copy of the resilient tables | What consumers of the resilient strategy read |

Bronze is loaded by Python. Silver and Gold are dbt models, run once per delivery with
`delivery_seq` as a variable. Each strategy has its own schema with the same table names.

## Strategies

| Strategy | Progress marker | Consumers read | Vulnerable to |
|---|---|---|---|
| `baseline` | Delivery is in Bronze | The tables dbt writes to | F01, F03, F04, F05 |
| `arrival-order` | Delivery is in Bronze | The tables dbt writes to | F02, F06, and all of the above |
| `resilient` | Delivery is part of a publication | `published` | An undeclared change of meaning (F05), a batch that never arrives (F03) |

`baseline` and `arrival-order` are experimental controls.

## Consistency model of the resilient strategy

### Transaction boundaries

| Transaction | Contents |
|---|---|
| Bronze load | Rows of one delivery and its ledger entry |
| Each dbt model | That model only |
| Status change | One row of `control.deliveries` |
| Publication | The four consumer tables and one row of `control.publications` |

A dbt invocation as a whole is **not** atomic. Between two models, the `resilient` schema can be
inconsistent, which is why consumers do not read it.

### States of a delivery

```mermaid
stateDiagram-v2
    [*] --> accepted: contract holds
    [*] --> rejected: contract or schema broken
    [*] --> unverifiable: no usable manifest, or unknown schema version
    accepted --> transformed: dbt models and tests pass
    accepted --> suspect: dbt tests fail
    suspect --> transformed: orders rebuilt from history, tests pass
    transformed --> published: nothing is blocking
    rejected --> [*]: superseded by a valid resend
    unverifiable --> [*]: superseded by a valid resend
```

- **Visible:** a state becomes visible when the publication transaction commits, and not before.
- **Published:** the content of `published`, described by the latest row of `control.publications`.
- **Blocking:** a publication is withheld while any delivery is accepted but not transformed, or is
  refused without a later copy of its batch having been transformed. A `suspect` delivery is accepted and not
  transformed, so it blocks too. A batch that is announced and
  missing does not block; it raises an alert.
- **Resuming:** run the pipeline again. Published deliveries are skipped, and the others continue
  from their last committed step.
- **Interrupted attempts:** nothing is cleaned up. Repeating a step gives the same result.
- **Not recoverable by retrying:** a landed file lost before the Bronze commit, a refused batch that
  is never resent, a state that keeps failing its dbt tests, a corrupted database file.

Consistent is not the same as current. After a failure, consumers keep a correct state that may be
several deliveries old. How old is measured, not hidden.

## Identities

| Identity | Scope | Same when repeated? |
|---|---|---|
| `experiment_id` | Configuration and logical inputs | Yes, on any machine |
| `run_id` | One execution, one directory, however often it is resumed | No |
| `attempt` | One try within a run: 1, 2, 3 | – |
| `batch_id` | A batch, given by the producer | Yes, for a resend |
| `delivery_seq` | One arrival | No |
| `generation` | One publication within a run | – |

Everything needed to investigate a run is in its directory:

| Question | Where |
|---|---|
| Where did it fail? | `attempts[].last_step` in `result.json`, `journal.jsonl` |
| What was received? | `landing/`, `deliveries` with verdicts and hashes |
| What was materialized? | `observations[].layers` |
| What was published? | `observations[].layers.publication`, `control.publications` |
| What was expected, and is absent? | `expectations` in `result.json`, `expected_deliveries.json` |
| How did it recover? | `journal.jsonl` for the later attempts: what was skipped, redone, published |
| Did it work, and is it right? | `recovery`, `integrity_status`, `divergences` |

## Decisions

**The oracle works on the source events, before the fault.** It has no concept of a duplicate, so
it cannot share a deduplication mistake with the pipeline. It is plain Python rather than SQL, and
is itself checked against `expected_*.csv`, written by hand. For conflicts there is no correct
source to derive a truth from. The oracle refuses such input, and the tests state the expected
outcome explicitly.

**States are compared as multisets of full rows.** Equal row counts prove little. Each difference
is classified as `missing`, `unexpected`, `wrong_multiplicity` or `wrong_content`.

**Execution and integrity are separate statuses.** `execution_status` says whether the pipeline
finished, and `integrity_status` whether the state is right. If execution fails in a way that the
experiment did not plan, integrity is `not_evaluated`.

**The resilient strategy recomputes instead of accumulating.** Event versions are added by set
difference over their full content, and affected orders are recomputed from their history. Doing it
twice gives the same rows. Skipping known `batch_id`s would be simpler, but would lose new events in
a batch that is resent with additions.

**One database per run.** Isolation comes from separate files, not from cleanup.

**Two baselines instead of one.** The phase 1 baseline is not vulnerable to late events. Changing it
would have altered the F01 results and mixed two faults in one control, so F02 has its own.

**The journal is evidence, not state.** Recovery decisions use only what is committed in the
database. Otherwise a crash between writing the journal and committing would mislead them.

**Publishing copies the tables.** It is the simplest way to change several tables in one
transaction. Versioned tables or a pointer to a generation would avoid the copy, at the cost of more
machinery than this data volume justifies.

**Hold everything rather than publish with a known hole.** While a batch is refused, nothing is
published, even if later batches are fine. A sequence gap, in contrast, only causes a warning,
because late events are normal.

**dbt runs inside the Python process.** Starting dbt takes seconds and parsing the project about
two, so the project is parsed once per process. SQL is still compiled for every delivery. dbt has
process-wide state, so within a process only one experiment uses it at a time, and its connection is
closed after every invocation.

**Interrupted attempts run in their own process.** It is forked from a clean server that has only
imported modules, which makes it a real process to kill without paying for the imports each time.

**One DuckDB thread per experiment.** The data is tiny, and one thread per core made parallel
experiments slower.

**dbt Core 1.x.** dbt v2 exists, but dbt-duckdb 1.12 was verified here with dbt Core 1.12, so the
dependency is limited to `<2`.

**An experiment can outlive its process.** What was done is saved in `progress.json` before and after
every attempt. Any process that gets the run's lock can continue, which is what lets Dagster and the
command line resume each other's runs. This file drives the *experiment*. The pipeline still decides
from its database alone.

**The orchestrator stays outside.** The core does not know Dagster, and a test runs it with Dagster
made impossible to import.

**A state that failed its tests is rebuilt, not merged into.** An incremental model adds to what is there. If
that is damaged, more merging cannot repair it, so the next attempt recomputes `orders` from the event
history. The trigger is a failed dbt test, which any pipeline could have. The oracle plays no part in it.

**A broken schema and an unknown one are different verdicts.** A file that contradicts its declared version is
`rejected`. A file of a version that nobody here knows is `unverifiable`: it may be perfect.

**Some failures are results.** A pipeline that stops because of a missing column did what the hypothesis says.
Only errors about data count as such. If the lab itself fails, the run is a failure and its data is not judged.

**The report is computed in Python, and drawn in the browser.** Two implementations of a verdict would
eventually disagree. The [Explorer](explorer.md) has no framework, no server and no database.

**Scenarios are Python, not YAML.** Eight scenarios do not justify a file format and a parser. There
is therefore no top-level `scenarios/` directory.

**No product entity.** No rule or indicator needs one yet.

## Source code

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
  conflicts.py     alerts about events that contradict each other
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
  export_check.py  looks for private data before a report is published
  publication.py   what the public demo has to have, and what is public now
  explorer/        HTML, CSS and JavaScript of the Explorer
  streaming/       the streaming lab (optional)
  lakehouse/       the lakehouse lab (optional)
  cli.py           command line interface
  orchestration.py Dagster definitions (optional)
dagster_home/      configuration of the local Dagster instance
dbt_project/
  models/          Silver and Gold: baseline/, arrival_order/, resilient/
  tests/generic/   dbt tests written for this domain
infra/            services of the optional labs, for Docker
fixtures/         hand-written events and expected results
tests/
docs/
```
