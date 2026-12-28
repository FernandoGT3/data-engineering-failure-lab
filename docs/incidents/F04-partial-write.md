# F04: Partial write and interrupted execution

**Mechanisms studied:** transaction boundaries, atomic publication, idempotent recovery

## Context

A pipeline can die between any two commits: the machine is preempted, the container runs out of
memory, a deploy restarts the worker. Some layers are then ahead of others. The scheduler restarts
the job, the job succeeds, and the alert is closed. Whether the *data* recovered is a separate
question, and usually nobody asks it.

## Hypotheses

1. A pipeline that uses "it is in Bronze" as its progress marker loses the interrupted delivery if
   it dies between Bronze and Silver.
2. A pipeline whose consumers read the tables dbt writes to exposes Silver and Gold that disagree.
3. If the state is published in one transaction together with its checkpoint, a crash at any point
   leaves consumers with a correct state, at most one delivery old, and a restart completes the work.

## Injection

`src/failure_lab/interruption.py` stops the first attempt while it processes one delivery (the
middle one by default). Two more attempts follow without any fault: a recovery, and a second
recovery that should find nothing to do.

| `--fail-point` | What is committed at that moment |
|---|---|
| `before-bronze-commit` | Nothing. The file has landed and Bronze rows are written in an open transaction |
| `after-bronze` (default) | Bronze |
| `after-silver` | Bronze and every Silver model. dbt was about to start Gold |
| `before-publish` | Bronze, Silver, Gold. In resilient, the publication is written in an open transaction |
| `after-publish` | Everything, but the attempt has not reported that it finished |

| `--fail-mode` | Effect |
|---|---|
| `kill` (default) | The process sends itself `SIGKILL`. No cleanup, no exception handler, no flush |
| `exception` | A Python exception. Connections close and open transactions roll back |

Every attempt runs in a new process. `after-silver` is inside a dbt invocation and only supports
`kill`: dbt 1.12 hangs if a callback raises an exception.

## Strategies

**Baseline.** Skips any delivery that is already in `bronze.deliveries`, and processes the rest.
Consumers read the `baseline` schema directly, so there is no moment at which a state is published.

**Resilient.** Decides what is left to do from what it committed:

1. Load Bronze, unless the delivery is there already. Rows and ledger entry share a transaction.
2. Run `dbt build`: models and tests, in the `resilient` schema, which consumers never read. Mark
   the delivery as transformed only if all of it succeeds.
3. In **one** DuckDB transaction, copy the four consumer tables to the `published` schema and record
   the publication.

Any step can be repeated, so recovering is just running again.

The journal (`journal.jsonl`) records each step for later analysis. It is deliberately not used for
decisions, because a line in a file and a commit in a database cannot be made atomic.

## Reproduce

```bash
uv run failure-lab compare partial-write
uv run failure-lab compare partial-write --fail-point after-silver
uv run failure-lab compare partial-write --fail-point after-silver --fail-delivery 5
uv run failure-lab run partial-write --fail-point before-publish --fail-mode exception
```

Python may print a `resource_tracker` warning about leaked semaphores. It is a true consequence of
the `SIGKILL`: the dead process did not release them.

## Results

Seed 42, 20 orders, 5 deliveries. Paid revenue in the ground truth: 3,212.60.

| Fail point | Baseline after the crash | Baseline after recovery | Resilient after the crash | Resilient after recovery |
|---|---|---|---|---|
| `before-bronze-commit` | 1 behind | correct | 1 behind | correct |
| `after-bronze` | 1 behind | **10 events lost, revenue 2,299.83** | 1 behind | correct |
| `after-silver` | **Silver and Gold disagree** | correct | 1 behind | correct |
| `after-silver`, last delivery | **Silver and Gold disagree** | **still disagree, revenue 2,692.42** | 1 behind | correct |
| `before-publish` | current | correct | 1 behind | correct |
| `after-publish` | current | correct | current | correct |

- "1 behind" is a complete and correct state, from one delivery earlier.
- The second recovery changed nothing in any case: same rows, and in resilient the same publication.
- With 20,000 orders (`--seed 7 --orders 20000`), the default fail point made the baseline lose
  9,603 events: revenue 2,864,677.83 instead of 3,605,854.38. Resilient recovered every row.

## Learnings

- **At `after-bronze`, the crash did no damage. The recovery did.** Right after the crash, baseline
  consumers saw a correct, slightly old state. The restart skipped the delivery, processed the next
  ones on top of the gap, and reported success.
- **Trying again does not help** when the progress marker is wrong. The marker has to be committed
  together with the result it stands for.
- **Some damage repairs itself, which hides the bug.** After `after-silver`, the next delivery
  rebuilds Gold. If the interrupted delivery was the last one, nothing ever does.
- **The baseline is fine at three of the five points.** A single crash test would probably miss the
  problem.

Several deaths in a row (`--fail-times 3`) change nothing for either strategy. The same incident with
Dagster doing the restarts is described in [orchestration](../orchestration.md).

## Limitations

- One process writes at a time. A second one is [refused](../concurrency.md), not coordinated with.
- The atomic step relies on data and checkpoint being in the same database. It does not carry over
  to a warehouse plus an external scheduler without a different protocol.
- Publishing copies whole tables, so its cost grows with the history.
- `SIGKILL` ends a process, not the machine. Power loss and disk corruption are not covered.
- If the landed file is lost before Bronze is committed, only the producer can recover it. If a
  state keeps failing its dbt tests, retrying does not publish it and a person has to intervene.
