# F10: Deletes and tombstones

**Mechanisms studied:** meaning of a tombstone, resurrection of deleted rows, memory of what was deleted

Part of the optional [streaming lab](../streaming.md).

## Context

For a deleted row, Debezium writes two records with the same key: a delete, which has the old values and a position in
the log, and a tombstone, which has no value at all. The first one is a business change. The second one exists for the
topic: it tells Kafka that compaction may remove the older records of this key.

| | Delete | Tombstone |
|---|---|---|
| Says | This row was deleted, by this transaction | Older records of this key are not needed |
| Position in the source | Yes | **No** |
| Counted in `END` | Yes | No |
| Can be told from a copy | Yes | **No** |
| Effect in this lab | The row goes, and history and revenue change | None |

## Hypotheses

Committed in `scenarios.py` before the consumers of this incident were written:

1. If each record arrives once, all strategies are right, also when a key is deleted and used again.
2. If Debezium sends deletes and tombstones again, strategies without an identity of changes repeat the effects.
3. A sink that also deletes on tombstones removes rows that exist again.
4. A sink that forgets the position of a row together with the row repeats the effects of deleted rows.

## Injection

The workload of `lifecycle` erases orders and writes them again with the same key, also within one transaction, and
gives others a new key. In `lifecycle-reemission`, Kafka Connect is killed with `SIGKILL` as in
[F08](F08-cdc-replay.md#injection), and the repeated part contains deletes and tombstones: 137 of 326 changes.

Two variants of `resilient` take part. Both are plausible designs, and both are right as long as nothing is repeated:

| Variant | Idea |
|---|---|
| `tombstone-deletes` | "The value is null, so the row is gone" |
| `position-in-row` | "The last position is a column of the row", as with an upsert that compares positions |

## Reproduce

```bash
uv run --extra streaming failure-lab streaming compare deletes
```

## Results

Seed 42, 20 orders: 94 transactions, 326 changes. All 16 runs reported success, with a lag of 0.

| | `lifecycle` | `lifecycle-reemission` |
|---|---|---|
| `commit-first`, `persist-first`, `checkpoint` | right | **38 order changes twice, revenue -1,906.89** |
| `resilient` | right | right |
| `complete`, `ordered` | right | right |
| `tombstone-deletes` | right | **37 living rows deleted: 10 orders and 27 items** |
| `position-in-row` | right | **12 order changes twice, revenue -5,541.23** |

All four hypotheses held.

- **A repeated tombstone deletes the living.** The key was deleted, written again, and then the old tombstone came a
  second time. Its delete is recognized by its position and ignored. The tombstone has nothing to recognize it by.
  Revenue stayed right, because it is not calculated from the rows. One check of the sink noticed it.
- **Deleting the memory with the row** makes the whole life of the row look like news when it is sent again. Each row
  ends up deleted again, so `orders` is right in the end. History and revenue were counted twice.
- **Resurrection was temporary.** With `checkpoint` and `position-in-row`, two deleted rows were visible again, until the
  repeated delete came as well. With `resilient`, none were. (Read again from the log of this run, one record at a time.)
  If the repetition had ended between the insert and the delete, they would have stayed.

### The first trial did not test hypotheses 3 and 4

In the first trial, Debezium sent 63 updates again, and **no delete**. The injected fault had not taken place. Both
variants ended up right, and the lab reported hypotheses 3 and 4 as refuted. That was a mistake of the experiment: a
prediction about repeated deletes cannot be refuted by a log without any.

| | What happened | What it says about the hypothesis |
|---|---|---|
| First trial of F10 | The fault was not in the log | **Nothing.** The injection failed |
| [`complete` in F11](F11-snapshot.md#results) | The fault was there, and the result was another one | **Refuted** |

The repeated part was then moved, and the hypotheses stayed as they were. The evidence of the first trial was kept. A
capture whose log does not contain its fault is now refused, before any strategy reads it: it needs a delete that was
sent again here, any change that was sent again in F08, and a second snapshot in F11.

## Learnings

- **Delete because of the delete.** A consumer needs nothing from a tombstone.
- **Remembering deleted rows is part of being idempotent.** The memory can end when their changes cannot come again,
  and not when the row is gone.
- **Lag, exit code and "it is only a retry" were the same** in the right and in the wrong runs.
- **An experiment that cannot fail is not evidence.** It has to be shown that the fault took place.

## Not covered

Compaction. Topics here keep every record. In a compacted topic, the insert and the delete can be gone while the
tombstone remains, and a new consumer would then see only the tombstone. Whether that can matter for a sink that began
earlier is open.
