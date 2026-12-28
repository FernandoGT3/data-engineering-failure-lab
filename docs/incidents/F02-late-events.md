# F02: Late and out-of-order events

**Mechanisms studied:** event time and arrival time, corrections to published results

## Context

A store goes offline and uploads its events hours later. A partition is slower than the others. All
events are valid, none is lost, none is repeated, but some arrive after newer ones.

## Semantics

| Concept | Rule |
|---|---|
| Event time | `occurred_at`. Descriptive: it never decides which event wins |
| Arrival time | `received_at` and `delivery_seq`. They never decide which event wins either |
| Order of updates | `sequence`, assigned per order by the source |
| Ties | Not possible for undisputed events. Two events that claim the same sequence are in conflict |
| Conflicts | As in phase 1: every version is quarantined, whatever the order of arrival |
| Materialization | With each delivery, for the orders it mentions |
| Publication | After each delivery, once the tests pass and no refused batch is outstanding |

| An event that arrives late and is… | Effect |
|---|---|
| older than the known state of its order | Kept in the history. The state does not change |
| newer than the known state of its order | The state and the affected day are corrected |
| about an unknown order | The order is created, from whatever event is known |
| identical to a known event | A retransmission ([F01](F01-duplicate-batch.md)), no effect |

Revenue is attributed to `order_date`, so a late payment corrects a **past** day that consumers have
already seen.

## Hypothesis

A pipeline that lets the last arrival win ends in a wrong state although it received every event.

## The phase 1 strategies were not vulnerable

The review before this phase showed that both existing strategies choose the state by the highest
`sequence`. The F01 baseline duplicates replayed events, but handles late ones correctly. Making it
vulnerable to both would have changed the F01 results and mixed two faults in one control.

So F02 has its own control, `arrival-order` (`dbt_project/models/arrival_order/`). It is a common
incremental model: deduplicate the incoming rows, then `merge` on `order_id`. It compares sequences
*within* the delivery, but never with the row it is about to overwrite.

## Injection

One batch, the middle one by default (`--late-batch`), arrives after all the others. The lab
observes the state before it arrives, after it, and after running the pipeline once more.

## Reproduce

```bash
uv run failure-lab compare late-events
uv run failure-lab compare late-events --source fixture
```

## Results

| Dataset | Moment | Ground truth of what had arrived | Arrival-order | Baseline | Resilient |
|---|---|---:|---:|---:|---:|
| Fixture | Before the late batch | 45.00 | 45.00 | 45.00 | 45.00 |
| | After | 145.00 | **100.00** | 145.00 | 145.00 |
| Seed 42, 20 orders | Before the late batch | 2,299.83 | 2,299.83 | 2,299.83 | 2,299.83 |
| | After | 3,212.60 | **2,767.09** | 3,212.60 | 3,212.60 |
| Seed 7, 20,000 orders | Before the late batch | 2,864,677.83 | 2,864,677.83 | 2,864,677.83 | 2,864,677.83 |
| | After | 3,605,854.38 | **3,017,082.96** | 3,605,854.38 | 3,605,854.38 |

Running the pipeline again changed nothing for any strategy.

In the fixture, the late batch has three events:

- `evt-003` pays `ord-A`. It is news, so the published revenue of 1 January is corrected.
- `evt-004` updates `ord-B`, which is already known to be paid. Under `arrival-order` the order goes
  back to `placed` and its revenue disappears.
- `evt-005` places `ord-C`, already known to be cancelled. Under `arrival-order` it is alive again.

## Learnings

- **Having all the data is not the same as having the right state.** `arrival-order` has zero missing
  events and still ends up wrong.
- **Published does not mean final.** The state before the late batch was right for what had arrived,
  and still had to be corrected. Consumers need to know that past days can change.
- **Sequence gaps are free evidence.** The source numbers events without gaps, so a gap proves that
  something is still missing. The resilient pipeline reports this as a warning and publishes anyway:
  late events are normal, and one incomplete order should not hold back everything else. The
  opposite does not hold: a missing *last* event leaves no gap.

## Limitations

- This depends on a source that assigns a reliable sequence. With only timestamps, clock differences
  would make the order ambiguous.
- There is no limit on lateness and no closing of periods: any past day can change at any time.
- Consumers are not notified of corrections. The lab records which days changed (`revised_days`).
- Lateness is simulated per batch, without real time passing.
