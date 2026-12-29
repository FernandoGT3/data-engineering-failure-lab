# F09: Cross-partition transactional consistency

**Mechanisms studied:** partial order, transaction metadata, publication of whole source transactions

Part of the optional [streaming lab](../streaming.md).

## Context

The source writes an order and its items in one transaction. Nobody can see one without the other. Kafka then stores
them in different partitions, and keeps an order only within each of them. A consumer that writes what it reads makes
the transaction visible one part at a time.

Four properties are easily taken for one:

| Property | Question | Who had it in [F07](F07-offset-commit.md) and [F08](F08-cdc-replay.md) |
|---|---|---|
| Atomicity in the sink | Is a group of records written as a whole? | `checkpoint`, `resilient` |
| Atomicity of the source | Does each *source* transaction appear as a whole? | Nobody |
| Observed state | Did the source ever look like this? | Nobody |
| Freshness | How old is that state? | Not promised |

## What Debezium offers

With `provide.transaction.metadata`, Debezium writes a `BEGIN` and an `END` for each transaction to a topic of its own.
`END` says how many changes of each table there were, and each change carries its position in the transaction
([documentation](https://debezium.io/documentation/reference/stable/connectors/postgresql.html#postgresql-transaction-metadata)).
This is information, and not a guarantee. What was observed on the logs of this lab:

- The topic has one partition, so the boundaries have an order, while the changes that they describe do not.
- They arrive before, between or after those changes.
- `id` is `txId:LSN`, and its LSN differs from event to event of one transaction. Only the part before the colon
  belongs to the transaction.
- The LSN of `END` is the position of the commit. It gives the order of the commits.
- Counts do not include tombstones. A changed key counts as two, because it is a delete and an insert.
- After a crash, boundaries are sent again as well. All copies were identical.

## Strategies

| | What it does | What it promises |
|---|---|---|
| `complete` | Keeps changes in the sink, in tables that nobody reads, until `END` has arrived **and** the positions 1 to n of each table are there. Then writes them in one DuckDB transaction | Each source transaction appears as a whole |
| `ordered` | The same, and only if all transactions that committed earlier are published | Every visible state is one that the source had |

Both keep offsets, held changes and effects in the same DuckDB transaction, so a crash cannot separate them. Copies are
recognized by transaction, table and position. A copy with other content is a
[conflict](F08-cdc-replay.md#when-two-records-claim-one-identity): both are kept, and publication stops.

A sink that reaches the end of the log and still holds something exits with code 4 instead of 0. It reports which
transactions wait, and what is missing.

## Hypotheses

Committed in `scenarios.py` before the two strategies were written, and after a look at what Debezium sends:

1. Both are right in every case of F07 and F08, and in all orders of arrival.
2. `ordered` never shows a state that the source did not have. `complete` can, although no transaction is torn.
3. If records are gone for ever, the strategies of F07 and F08 report success with wrong data, and these two say that
   they are incomplete.

## Injection

| `--case` | Fault |
|---|---|
| `crash-writing` | `SIGKILL` between two effects of one group |
| `boundaries-first` | The consumer reads the topic with the boundaries first, and then the changes |
| `boundaries-last` | The other way round |
| `expired-records` | A consumer is killed. Before it returns, Kafka deletes 8 records of one partition that it had not read, as retention would, but at the request of the lab. The next attempt refuses to skip them, and the one after that is told to |

## Reproduce

```bash
uv run --extra streaming failure-lab streaming compare source-transactions
uv run --extra streaming failure-lab streaming compare source-transactions --case expired-records
```

## Results

Seed 42, 20 orders: 59 transactions, 154 changes. The states were looked at after every commit of the sink.

| | The four strategies of F07 and F08 | `complete` | `ordered` |
|---|---|---|---|
| States that show part of a transaction, `healthy` | 74 to 85 of 76 to 88 | 0 of 88 | 0 of 90 |
| The same, `crash-writing` | 15 or 16 of 17 or 18 | 0 of 30 | 0 of 30 |
| States that the source never had, `boundaries-first` | – | **14 of 30** | 0 of 30 |
| `expired-records` | **Success, no lag, wrong** | Incomplete, exit code 4 | Incomplete, exit code 4 |

- **All three hypotheses held.** The consumers of `healthy` read while the source is changing, so its figures vary from
  run to run. In another one, `complete` had 16 impossible states there.
- **Whole transactions are not enough.** `complete` can show a later transaction without an earlier one. No row is
  half written, and still the source never looked like that.
- **`END` is not proof.** Among the transactions that waited in `expired-records` are some whose `END` arrived and whose
  changes did not.
- **Stopping costs freshness.** `ordered` stays at the last state that it can prove, before the first incomplete
  transaction. 32 order changes were missing at the end, and 2,639.67 of revenue. `complete` went on, and missed 5. One
  shows an old truth, the other a recent state that never existed, in 8 of 31 looks.

### The price

| | Healthy | Boundaries last |
|---|---:|---:|
| Changes held back at most, of 154 | 101 to 124 | 154 |
| Transactions held back at most, of 59 | 47 to 49 | 59 |
| Size of what was held | 85 to 105 KB | 131 KB |

- **Delay:** the consumer takes turns between partitions, and the topic of the boundaries is the longest one. Its
  position decides how much waits. Reading it with priority helped: 37 changes in `boundaries-first`.
- **Memory:** what is held is in DuckDB, not in the memory of the process. It has no limit. A transaction that never
  ends would hold everything after it for ever.
- **Retention:** the identity of every published change is kept, to recognize copies: one row for each change, for
  ever. It could be shortened to what Debezium may send again, which this lab does not calculate.
- **Complexity:** 442 lines, in addition to the 234 of the sink of the other strategies.

## What is guaranteed, and by what

`ordered` shows only states of the source, **if all of this is true**:

1. The boundaries arrive in one partition, in the order of the commits. If one has a commit position that is not after
   the known ones, the sink stops.
2. No boundary is missing. A gap in the offsets of that partition stops publication there. Boundaries that Debezium
   never wrote would leave no gap, and nobody would notice.
3. The order of the commits in the log is the order in which PostgreSQL made them visible. This is so for one session
   after the other. For commits at almost the same time, PostgreSQL does not promise it, and this was not tested.
4. All captured tables are consumed. A transaction that also changed others is whole only as far as the sink can see.

Nothing here is a distributed transaction. PostgreSQL, Kafka and DuckDB commit on their own. What is atomic is the
publication in DuckDB, and what makes it correct is evidence that was collected before.

## Learnings

- **An `END` says what should be there. Only counting says that it is.**
- **Consistency is bought with freshness.** Where readers can live with an order that lacks an item for a second,
  `resilient` is simpler and faster.
- **Lag does not see waiting.** It is 0 while transactions wait. What is held back needs a metric of its own.
- **"Incomplete" is a third result.** With only success and failure, a consumer that lost its records has to choose
  between a lie and a retry that cannot help.

## Not covered

More than one partition or more than one connector for the boundaries, transactions larger than memory, changing numbers
of partitions, and several consumers that would have to publish together (F13).
