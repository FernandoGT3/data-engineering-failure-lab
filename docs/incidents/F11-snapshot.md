# F11: Snapshot and streaming consistency

**Mechanisms studied:** initial snapshot, its repetition after a crash, and the transition to the log

Part of the optional [streaming lab](../streaming.md).

## Context

A connector that begins with a database in use reads all rows first, the snapshot, and then the log from the position of
that snapshot. Debezium takes care of the transition, and it does so without a gap, **if the snapshot ends and its
position is saved**. If Kafka Connect dies before that, it takes another snapshot. Kafka then contains two of them, or
one and a half, and the rows of both look the same.

A row of a snapshot is not a change:

| | Change | Row of a snapshot |
|---|---|---|
| Says | What happened | What was there |
| LSN | Its own position | The position of the snapshot, the same for all rows |
| Transaction | Yes, with a place in it | None |
| Arrives again | With the same position | In another snapshot, with **another** position, and maybe other values |
| Deleted rows | A record | **Absent, without a word** |

## Hypotheses

Committed in `scenarios.py` after a probe of what Debezium sends, and before a strategy could handle snapshots:

1. If one snapshot ends normally, all strategies are right.
2. If a snapshot is repeated, the strategies that write record by record keep rows that were deleted in between. These
   are neither in the second snapshot nor in the log.
3. A sink that takes a complete snapshot as a *replacement* of its state is right. This was expected of `complete` and
   of `ordered`.

## Injection

The source has orders before the connector begins. The snapshot is stopped for a moment by a lock that its query needs,
so that other sessions certainly commit while it is read.

| `--case` | What happens |
|---|---|
| `snapshot` | The source changes during the snapshot, which then ends |
| `snapshot-interrupted` | `SIGKILL` to Kafka Connect with some of the rows in Kafka. Rows are deleted and changed. It starts again, and takes a second snapshot while a transaction is open |
| `snapshot-repeated` | The same, but after the first snapshot had ended and changes had followed |

The lab makes Kafka Connect save its positions so rarely that, in these runs, it only happened when a connector was
stopped, as in [F08](F08-cdc-replay.md#injection). With the default of a minute, `snapshot-repeated` would need a crash
before the first saving. How likely that is depends on the installation.

## Strategies

| | A row of a snapshot is |
|---|---|
| `commit-first`, `persist-first`, `checkpoint`, `resilient` | Written by key, as a change would be |
| `complete`, `ordered` | Held until the snapshot is proven complete, and then **replaces** the tables |

A snapshot counts as complete if Debezium reported its end, its last row is there, and the number of rows of each table
is the reported one. Transactions that committed before its position are then not applied: it contains them. The first
transaction after a snapshot says that it knows no earlier commit, so `ordered` waits there for the rows.

## Reproduce

```bash
uv run --extra streaming failure-lab streaming compare snapshot
```

## Results

Seed 42, 20 orders. In all runs the lag was 0.

| | `snapshot` | `snapshot-interrupted` | `snapshot-repeated` |
|---|---|---|---|
| `commit-first`, `persist-first`, `checkpoint` | right | **success, revenue +7,662.99** | **success, revenue +7,477.33** |
| `resilient` | right | **success, revenue +7,648.23** | **success, revenue +7,462.57**, or [+7,477.33](#a-change-at-the-very-position-of-a-snapshot) |
| `complete` | incomplete | incomplete | incomplete |
| `ordered` | right | right | right |

- **Hypotheses 1 and 2 held**, except for `complete`.
- **Hypothesis 3 is refuted for `complete`, in all three cases.** It has no order, so it published a transaction from
  after the snapshot while rows of the snapshot were still on their way. Replacing the state would then have undone that
  transaction. It noticed the contradiction, kept both, and stopped with exit code 4. It was never wrong without saying
  so.
- **That depends on the order of arrival.** In a trial with 6 orders, `complete` happened to be right. It is unreliable
  here, and does not always fail.
- **`resilient` is wrong twice.** Beside the deleted rows that it kept, it ignored a real update, worth 14.76. The
  update was *written* before the second snapshot, and *committed* after it, so its LSN is lower than that of the rows,
  which do not contain it. To compare the position of a change with that of a snapshot is a mistake. The position of its
  commit has to be compared, and only `END` has it.
- `ordered` showed no state that the source did not have.

### A change at the very position of a snapshot

A snapshot has the position at which the log ended, so the next change can begin exactly there. In the first captures it
never did, because something else had been written to the log in between. When Kafka Connect was made to start in 4 seconds
instead of 26, it happened in some captures, on two machines.

`resilient` then had a row of the snapshot and a change with the same topic, key and LSN. It took them for two versions of
one change, ignored the later one, and stopped with exit code 4. It lost a real change, although it said so. **This was a
defect of the strategy, found by repeating the experiment and not by a hypothesis.** The change is the later one, and is
written now. The records are part of the tests.

The outcomes and the hypotheses are the same as before. The amount is not always: the update worth 14.76 is only ignored if
its position is before that of the snapshot. If it is not, `resilient` is as wrong as the other three.

### Do the identities of a change also work for a row?

No. Each candidate was compared on the log of `snapshot-repeated`, where 63 rows or changes are there twice:

| Identifier | Hidden | Repeated |
|---|---:|---:|
| Topic, key, LSN | 0 | 63 |
| `txId`, table, position | 0 | 63 |
| Highest LSN per topic and key | **2** | 63 |

In a log in which a change begins at the position of the snapshot, the first identifier also hides that change.

They take every row of a second snapshot for news, which is harmless for a table that is written by key and wrong for
anything that accumulates. And the third one, which was right in F08, now hides real changes. Rows need a policy of
their own: the unit is the snapshot, and not the row.

## Learnings

- **A snapshot is a state, and has to replace a state.** Merging it row by row cannot express that something is absent.
- **"At least once" does not cover this.** Every record was delivered, some of them twice, and none of them says that
  the row is gone.
- **Replacing has a price:** the rows of the snapshot are held a second time in the sink until it is complete, and the
  history of changes begins again at the snapshot. One check of the sink reports that hole, correctly.
- **After a repeated snapshot, compare with the source.** All of these errors were found by a
  [reconciliation](../streaming.md#reconciliation), and none by the consumer that made them.

## Not covered

Incremental and ad hoc snapshots, snapshots of tables that are added later, tables that do not fit in the sink twice,
and a transaction that commits at almost the same moment as the snapshot begins.
