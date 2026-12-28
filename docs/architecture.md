# Architecture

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
| Conflict | Known | Different | Every version quarantined |
| Conflict | New | `sequence` already used by another event of the order | Both events quarantined |

### Materialization rules

- The state of an order is its undisputed event with the highest `sequence`, whatever the order of
  arrival.
- A conflict has no winner. Choosing the first or the last version would be arbitrary, so all
  versions are kept as evidence, none is applied, and the order is marked `has_conflict`. Its state
  falls back to the last undisputed event. If there is none, the order stays visible with an
  unknown state and does not count towards revenue.
- Daily revenue is the sum of the amounts of orders whose current status is `paid`, by `order_date`.

## Layers

| Layer | Content | Rule |
|---|---|---|
| Landing | One Parquet file per delivery | Kept as delivered |
| Bronze | `bronze.deliveries`, `bronze.order_events` | Append only, never deduplicated, file hash recorded |
| Silver | `order_events`, `orders` (and `event_versions`, `quarantined_events` in resilient) | The strategy under test |
| Gold | `daily_revenue` | Same macro for both strategies, so differences come from Silver |

Bronze is loaded by Python. Silver and Gold are dbt models, run once per delivery with
`delivery_seq` as a variable. Each strategy has its own schema with the same table names.

## Decisions

**The oracle works on the source events, before the fault.** It has no concept of a duplicate, so
it cannot share a deduplication mistake with the pipeline. It is plain Python rather than SQL, and
is itself checked against `expected_*.csv`, written by hand. For conflicts there is no correct
source to derive a truth from. The oracle refuses such input, and the tests state the expected
outcome explicitly.

**States are compared as multisets of full rows.** Equal row counts prove little. Each difference
is classified as `missing`, `unexpected`, `wrong_multiplicity` or `wrong_content`.

**Execution and integrity are separate statuses.** `execution_status` says whether the pipeline
finished, and `integrity_status` whether the state is right. If execution fails, integrity is
`not_evaluated`.

**The resilient strategy recomputes instead of accumulating.** Event versions are added by set
difference over their full content, and affected orders are recomputed from their history. Doing it
twice gives the same rows. Skipping known `batch_id`s would be simpler, but would lose new events in
a batch that is resent with additions.

**One database per run.** Isolation comes from separate files, not from cleanup.

**dbt runs inside the Python process.** Through `dbtRunner`, a delivery took about 0.7 s, compared
with 3.6 s for a new `dbt` process (measured once, on one machine). The adapter keeps its connection
open, so one process must not run experiments concurrently. The tests use separate worker processes.

**dbt Core 1.x.** dbt v2 exists, but dbt-duckdb 1.12 was verified here with dbt Core 1.12, so the
dependency is limited to `<2`.

**Scenarios are Python, not YAML.** Two scenarios do not justify a file format and a parser. There
is therefore no top-level `scenarios/` directory.

**No product entity.** No rule or indicator needs one yet.
