# F06: Wrong update key

**Mechanisms studied:** incremental materialization, what each kind of test can see, repair from history

## Context

An incremental model does two things: it computes some rows, and it merges them into a table. The key that
decides which rows get replaced is one line of configuration. If a deployment gets it wrong, the SQL is
still right, its unit tests still pass, and the table is damaged a little more by every run.

## Hypotheses

1. Tests of the *transformation* do not notice, because the rows it computes are correct.
2. Tests of the *table* notice rows that are repeated. Rows that are absent take a reconciliation with
   another table.
3. Correcting the key does not repair the table. Rebuilding it from the event history does.

## Injection

The key of the `orders` model is a dbt variable, so the lab breaks the model that really runs.

| `--update-key` | dbt configuration | Effect |
|---|---|---|
| `last-event` (default) | merge on `last_event_id` | Too narrow: each update looks like a new order |
| `order-date-merge` | merge on `order_date` | Too broad: orders of one day overwrite each other |
| `order-date-replace` | delete and insert by `order_date` | Too broad: the day is deleted, and only the orders of this delivery come back |

The wrong key is live from the middle delivery (`--regression-from`) until the last but one. The last
delivery is processed with the right key again.

## Strategies

**Baseline.** Rebuilds the whole table every time. It has no update key, and so is immune.

**Arrival-order.** Merges into the table that consumers read.

**Resilient.** Merges into a table that consumers do not read, and runs the dbt tests before publishing.
If they fail, the state is rejected, the delivery is marked `suspect`, and the next attempt rebuilds
`orders` from the event history instead of merging into a table that can no longer be trusted.

## Reproduce

```bash
uv run failure-lab compare wrong-update-key
uv run failure-lab compare wrong-update-key --update-key order-date-merge
uv run failure-lab compare wrong-update-key --update-key order-date-replace
uv run failure-lab compare wrong-update-key --update-key order-date-replace --seed 255
```

The last command refutes a hypothesis, and exits with code 3. See the learnings.

## Results

Seed 42, 20 orders, 5 batches. Paid revenue in the ground truth: 3,212.60. All hypotheses held.

| Key | Arrival-order, wrong key live | Arrival-order, key corrected | Resilient, wrong key live | Resilient, key corrected |
|---|---|---|---|---|
| `last-event` | **orders repeated** | **still**, 27 rows, 3,309.04 | 1 behind | correct |
| `order-date-merge` | **orders lost and repeated** | **still**, 15 rows, 2,180.46 | 1 behind | correct |
| `order-date-replace` | **5 orders lost** | **still**, 15 rows, 2,150.37 | 1 behind | correct |

The baseline was correct throughout.

Which tests failed while the wrong key was live:

| Kind of check | Example | `last-event` | `order-date-merge` | `order-date-replace` |
|---|---|---|---|---|
| Unit test of the transformation | dbt unit tests of the two models | passes | passes | **passes** |
| Constraint on the table | `unique` | fails | fails | **passes** |
| Rule about each row | `holds_latest_sequence` | fails | passes | **passes** |
| Reconciliation with the events | `covers_every_order` | passes | fails | **fails** |
| Comparison with the ground truth | the lab's oracle | fails | fails | fails |

## Learnings

- **Each kind of test answers another question.** Unit tests check what is about to be written.
  Constraints check the rows that are there. Only a reconciliation notices the ones that are not.
- **The most destructive key left the cleanest table.** With `order-date-replace`, every row that remained
  was unique, valid and up to date. A quarter of the orders was gone.
- **This incident found a gap in the lab itself.** The resilient strategy did not have
  `covers_every_order`. Without it, its gate would have published the state with lost orders, and a test
  proves that. The reconciliation was added for all strategies in this phase.
- **Correcting the key repaired nothing,** except by luck.
- **Sometimes there is luck.** With seed 255, later updates happened to touch every damaged order, and the
  table was right again before anybody repaired it. The hypothesis for arrival-order is *refuted* there. A
  search over 399 seeds found ten such cases. Consumers had seen wrong data all the same, and a check of
  the final state alone would have reported that nothing ever happened.

## Limitations

- The rebuild needs the complete event history. If old events are deleted, there is nothing to rebuild
  from.
- The baseline is immune because it recomputes everything, which is affordable at this scale only.
- `covers_every_order` compares with `order_events`. If that table is wrong too, they agree.
- Between the deployment and its correction, the resilient strategy publishes nothing.
