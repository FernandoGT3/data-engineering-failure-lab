# F01: Duplicate batch replay

**Mechanism studied:** idempotency

## Incident

A batch that was already processed is delivered again: same `batch_id`, same events, same bytes.
This is what happens when a producer retries after a lost acknowledgement, or when someone reruns
an export. No component reports an error.

The lab delivers all batches in order and then repeats one, by default the middle one.

## Strategies

**Baseline** (`dbt_project/models/baseline/`) is an experimental control, vulnerable on purpose. It
appends every delivered row and finds the current state of an order by joining to its maximum
`sequence`. That join assumes each event is stored once. After a replay it returns the order twice.

**Resilient** (`dbt_project/models/resilient/`) adds an event only if that exact content is new, and
recomputes the affected orders from their history.

## Results

```bash
uv run failure-lab compare duplicate-batch --source fixture
uv run failure-lab compare duplicate-batch
uv run failure-lab compare duplicate-batch --seed 7 --orders 20000
```

| Dataset | Measure | Ground truth | Baseline | Resilient |
|---|---|---:|---:|---:|
| Fixture | Events | 8 | 11 | 8 |
| | Orders | 4 | 5 | 4 |
| | Paid revenue | 145.00 | 245.00 | 145.00 |
| Seed 42, 20 orders | Events | 49 | 59 | 49 |
| | Orders | 20 | 24 | 20 |
| | Paid revenue | 3,212.60 | 4,125.37 | 3,212.60 |
| Seed 7, 20,000 orders | Events | 48,018 | 57,621 | 48,018 |
| | Orders | 20,000 | 23,984 | 20,000 |
| | Paid revenue | 3,605,854.38 | 4,347,030.93 | 3,605,854.38 |

In all three cases both strategies executed successfully. The baseline violated integrity, and the
resilient state had no divergence from the ground truth in any row.

## The damage is only partly visible

In the fixture, the replayed batch contains events of three orders, but only `ord-A` is duplicated
in Silver. `ord-B` and `ord-C` were updated by a later batch, so the replayed events are no longer
their latest ones. They are still duplicated in `order_events`, waiting for any query that counts or
sums events.

Replaying the first batch instead hides the problem completely:

```bash
uv run failure-lab run duplicate-batch --strategy baseline --source fixture --replay-batch 1
```

Paid revenue is correct (145.00) and there are 4 orders, as expected, but `order_events` has 10 rows
instead of 8. A check on the final indicator would pass. This is why the lab validates every layer.

## Detection

dbt's `unique` test, run on the baseline tables, fails in both cases above. This is the one incident
of the four that conventional tests catch completely. See [evaluation.md](../evaluation.md).

## What this does not show

The experiment covers sequential redelivery to a single local database. It does not cover
concurrent deliveries, a crash in the middle of a write, or delivery semantics across systems.
