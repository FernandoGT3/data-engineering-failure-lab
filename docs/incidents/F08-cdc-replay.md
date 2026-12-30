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

Kafka Connect tries to save positions [once a minute by default](https://kafka.apache.org/41/generated/connect_config.html).
**The lab sets this to an hour**, which no experiment reaches. So in this lab, positions were saved when a connector was
stopped, and the crash always falls between a delivery and its saving. Such a gap can exist wherever records and positions
are written separately, which is the default. With `exactly.once.source.support`, Kafka Connect writes both in one transaction.
That mode was not tested. How much falls into the gap is a setting of this experiment, and says nothing about other
installations.

**Corrected on 2026-12-30.** Until version 0.2.0 this was not true: the image [replaced the setting](../streaming.md#the-image-of-kafka-connect)
by its default of a minute. A position could have been saved between the stop and the crash, some seconds later. In all
captures of `reemission` with this data that were kept, 56 records were sent again, so it did not happen in any of them.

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

| | Records read again, tombstones included | Changes sent again, at new offsets | `commit-first`, `persist-first` | `checkpoint` | `resilient` |
|---|---:|---:|---|---|---|
| `rewind` | 85 | 0 | **30 order changes twice, revenue +1,808.29** | right, 85 skipped by offset | right, 85 skipped by offset |
| `reemission` | 0 | 56 | **20 order changes twice, revenue +3,847.29** | **the same damage** | right, 56 skipped by LSN |

- **`checkpoint` fails in `reemission`, without a trace.** It never read a record twice, its position was exact, and its
  revenue is wrong.
- The 85 records of `rewind` are 72 changes and 13 tombstones, and 30 of those changes are of orders. The 56 changes of
  `reemission` include 20 of orders. Only these are counted twice in the history and in the revenue.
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
| **`txId`, table, position in the transaction** | **0** | **0** | Needs [transaction metadata](F09-source-transactions.md#what-debezium-offers) |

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

- **One cluster.** LSNs and transaction numbers mean nothing in another one. After a restore, a failover to a replica
  that was behind, or a major upgrade by dump and load, both begin again somewhere else. [See below](#a-source-that-was-made-again).
- **One name for the source.** The topic is part of the identity, so a connector with another prefix repeats everything.
- **Keys that change.** Debezium writes a delete and an insert, with different keys and the same LSN. The key is part of
  the identity, so this works. [F10](F10-deletes.md) includes it.
- **Rows of a snapshot.** They have no identity of this kind. See
  [F11](F11-snapshot.md#do-the-identities-of-a-change-also-work-for-a-row).
- **Tombstones.** They have none at all.
- **Numbers that are used again.** `txId` has 32 bits, and PostgreSQL starts again after about 4 billion transactions.
  This was not tested.
- **Intended reprocessing.** After a bug fix, a replay into the same sink has no effect. The sink has to be started
  empty.
- **Growth.** One entry per entity, for ever.

## A source that was made again

Two PostgreSQL clusters were created from the same image, and each ran the workload with a seed of its own. Of 126
changes in the second one, this many had an identity that the first one had already given to *another* change:

| Identifier | Claimed twice, of 126 |
|---|---:|
| `txId` | 126 |
| `txId`, table, position | 113 |
| LSN | 62 |
| Topic, key, LSN | 30 |

Then the second log was appended to the first, as if somebody had restored the source and kept the topics. **This is a
simulation**: the records are real, their sequence is not.

- `resilient` ignored **97 of 126 real changes** as old, and reported success. In the other order it was 109.
- `complete` and `ordered` stopped with 153 conflicts, and left the sink as it was.

No identifier from inside a database can cover this. What the lab does is refuse to continue when it can see the
contradiction. After a restore, the sink has to be built again from a new snapshot, under a new topic prefix.

## When two records claim one identity

If a record has the identity of a known one and says something else, one of them is wrong, and no rule can tell which.
The sink then keeps both in a table of conflicts, writes neither over the other, and exits with code 4. The strategies
of [F09](F09-source-transactions.md) publish nothing more after that.

`resilient` can do this only for the last change of each entity, because it remembers no other. If the position is lower
than the last one, it takes the record for an old one, whatever it says. That is how the 97 changes were lost.

## Not covered

Compacted topics, and the exactly-once mode of Kafka Connect. Records that were removed before they were read are part
of [F09](F09-source-transactions.md).
