# F08: CDC replay and duplicate processing

**Mechanisms studied:** replay of offsets, repeated capture, identity of a change

Part of the optional [streaming lab](../streaming.md).

## Context

"Kafka may deliver twice" describes at least two different things. A consumer can read the same record again, because
its offset was not confirmed or was moved back. And the source connector can write the same change again, as a new record
at a new offset. For the consumer, the second kind looks exactly like news.

| Situation | Offset | LSN | What should happen |
|---|---|---|---|
| The same record is read again | Same | Same | No effect |
| Offsets of the group are moved back | Same | Same | No effect |
| Debezium sends a change again | **New** | Same | No effect |
| The row changes again | New | New | Applied |
| The row gets the same values again, or an old value returns | New | New | Applied: it did happen |
| The client repeats a request, and the application writes again | New | New | Applied. Whether it *should* have happened is a question for the application |

The last three are part of every workload of this lab, so a sink that is too eager to deduplicate fails even in the
healthy case.

## Hypotheses

Committed in `scenarios.py` before the first consumer was written. That Debezium repeats changes after a crash is
[documented](https://debezium.io/documentation/reference/stable/connectors/postgresql.html), and a trial had shown the
mechanism before this lab was built.

1. When offsets are moved back, strategies without a position in the sink repeat the effects.
2. The position in the sink is enough against that.
3. The position in the sink is **not** enough when Debezium sends changes again.
4. The identity of the change in the source is.

## Injection

**`rewind`.** The consumer reads the whole log. The offsets of its group are then moved back to the middle of each
partition, with the same Kafka request as `kafka-consumer-groups.sh --reset-offsets`, and the consumer is started again.

**`reemission`.** After a third of the workload, the connector is stopped and resumed, which saves its position. After
the second third, when Kafka has all records, Kafka Connect gets `SIGKILL`. It starts again from the saved position, and
Debezium reads that part of the PostgreSQL log a second time. The last third follows.

Kafka Connect normally saves positions once a minute. Here it does so only when a connector stops, so the crash always
falls between a delivery and its saving. The mechanism is the same. The size of the repeated part is a choice of the lab.

## Strategies

Those of [F07](F07-offset-commit.md#strategies). For each topic and key, `resilient` also keeps the LSN of the last
change that it wrote, in the same transaction, and ignores what is not after it. Entries of deleted rows are kept:
otherwise a repeated insert would bring the row back.

## Reproduce

```bash
uv run --extra streaming failure-lab streaming compare cdc-replay
uv run --extra streaming failure-lab streaming compare cdc-replay --case reemission --seed 13
```

## Results

Seed 42, 20 orders. All 8 runs reported success, with a lag of 0.

| | Records read again | Changes at new offsets | `commit-first`, `persist-first` | `checkpoint` | `resilient` |
|---|---:|---:|---|---|---|
| `rewind` | 85 | 0 | **30 order changes twice, revenue +1,808.29** | right, 85 skipped by offset | right, 85 skipped by offset |
| `reemission` | 0 | 56 | **20 order changes twice, revenue +3,847.29** | **the same damage** | right, 56 skipped by LSN |

- **`checkpoint` fails in `reemission`, without a trace.** It never read a record twice, its position was exact, and its
  revenue is wrong.
- `orders` and `order_items` ended up right in every run, because they are written by key. The history and the revenue
  did not.
- **Exposure:** in `reemission`, 18 of 24 states that readers could see were wrong in the first three strategies, and
  none in `resilient`.
- With seed 13, deletes were repeated as well, tombstones included, with the same outcome.

### Which identifier?

Every record of the log was compared with the change it came from, which the lab knows from the version written by the
application. *Hidden* changes are different ones that an identifier takes for one, and would lose. *Repeated* ones are
copies that it takes for news.

| Identifier | Hidden | Repeated | |
|---|---:|---:|---|
| Offset | 113 | 13 | Every partition counts from 0 |
| Topic, partition, offset | 0 | 56 | Identifies the record, not the change |
| Key | 66 | 0 | Every update would be a duplicate |
| Key and values | 8 | 0 | Loses values that return, and repeated requests |
| `txId` | 95 | 0 | A transaction has several changes |
| LSN | 46 | 0 | Rows written by one `COPY` share it |
| **Topic, key, LSN** | **0** | **0** | |
| Highest LSN per partition | 26 | 0 | Overlapping transactions make it go back |
| **Highest LSN per topic and key** | **0** | **0** | What `resilient` uses: one number per entity |

154 changes, 56 of them captured twice.

### What Debezium produced

- The two copies had the same `before`, `after`, `op` and `source`, in all 56 cases. Only `ts_ms` differed, the time of
  capture. A hash of the whole record would not have recognized them.
- Copies went to the same partition, because they have the same key.
- 66 of 154 changes shared their LSN with another one. The largest transaction had 8 changes.
- Tombstones carry nothing about their origin. They cannot be told apart, and the lab only counts them.

## Learnings

- **An offset says where a record is.** Deduplicating by it protects against reading twice, and not against writing
  twice.
- **The LSN alone is not an identity.** This is easy to miss: with single inserts it looks like one.
- **Deduplication can lose data.** Six of these nine rules hide real changes, and most would pass a test that only
  repeats records.
- **CDC repeats what happened, not what should have happened.** A payment that the application recorded twice is two
  changes, and the sink must show both.

## A trap in the client

In `confluent-kafka`, a message has the length of its value, so a tombstone is false in Python. A consumer with
`if not message: continue` ignores every tombstone. The lab found this because its consumer has to reach the exact end
of the log, and with that line it never did.

## Limits of this identity

- **One cluster.** LSNs mean nothing in another one. After a restore, a failover to a replica that was behind, or a
  major upgrade by dump and load, they can be lower than those in the sink. `resilient` would then ignore real changes,
  without a sign. This was not tested.
- **One name for the source.** The topic is part of the identity, so a connector with another prefix repeats everything.
- **Keys that change.** Debezium writes a delete and an insert, with different keys and the same LSN. The trial showed
  this, and the workload does not include it.
- **Intended reprocessing.** After a bug fix, a replay into the same sink has no effect. The sink has to be started
  empty.
- **Growth.** One entry per entity, for ever.

## Not covered

Snapshots that overlap with changes (F11), compacted topics, retention that has removed the records, and the exactly-once
mode of Kafka Connect.
