# Streaming and CDC lab

Optional, and in development: it is not part of version 0.1.1 or of the public demo.

```
PostgreSQL → Debezium → Kafka → consumer → DuckDB → validation
```

The batch lab delivers files. Some failures do not exist there: an offset that is confirmed at the wrong moment, a log
that is read again, a change that arrives twice at different positions. Kafka, Kafka Connect, Debezium and PostgreSQL
are therefore real here. The faults are a `SIGKILL` to the consumer, a `SIGKILL` to Kafka Connect, and offsets that
are really moved in Kafka.

| Incident | Scenario | Question |
|---|---|---|
| – | `healthy` | Does the sink end up equal to the source, with nothing broken? |
| [F07](incidents/F07-offset-commit.md) | `consumer-crash` | What does a crash between the sink and the offset cost? |
| [F08](incidents/F08-cdc-replay.md) | `cdc-replay` | How can a repeated change be recognized? |

## Run it

You need Docker Engine 25 and Compose 2.20.2 or later, and about 2.5 GB of disk for three images.

```bash
uv sync --locked --extra streaming
uv run --extra streaming failure-lab streaming up         # under a minute, once the images are there
uv run --extra streaming failure-lab streaming compare healthy
uv run --extra streaming failure-lab streaming compare consumer-crash
uv run --extra streaming failure-lab streaming compare cdc-replay
uv run --extra streaming failure-lab streaming evaluate   # everything: 28 runs, one or two minutes
uv run --extra streaming failure-lab streaming down
```

`--seed`, `--orders`, `--group-size` and `--kill-group` change an experiment, and `--case` selects one. Exit codes are
[those of the other commands](cli.md): 0 if every hypothesis held, 3 if one was refuted. `evaluate` writes
`reports/streaming/results.md` and `results.json`.

The evidence is under `artifacts/streaming/<capture>/`:

| File | Content |
|---|---|
| `workload.jsonl` | What the application meant to change, in the order of the commits |
| `log.jsonl` | Every record of the topics, complete, as Debezium wrote it |
| `capture.json` | Versions, image digests, end offsets, and the proof that the capture is complete |
| `identities.json` | [Which identifiers work](incidents/F08-cdc-replay.md#which-identifier) on this log |
| `runs/<case>--<strategy>/journal.jsonl` | Each step of the consumer, with offsets received and confirmed |
| `runs/<case>--<strategy>/result.json` | Attempts, exit codes, lag, progress, divergences, verdict |
| `runs/<case>--<strategy>/sink.duckdb` | The sink itself |

Most of its size is DuckDB files. Nothing deletes them by itself.

## Technologies

Checked on 2026-12-28. Debezium 3.8 was
[built and tested with Kafka 4.4.0](https://debezium.io/releases/3.8/release-notes), and
[tested with PostgreSQL 15 to 19](https://debezium.io/releases/).

| Component | Version | License | Why |
|---|---|---|---|
| PostgreSQL | 17.12 | PostgreSQL License | Logical decoding with `pgoutput`, built in |
| Debezium on Kafka Connect | 3.8.0.Final | Apache-2.0 | The capture under study |
| Apache Kafka | 4.4.0 | Apache-2.0 | One broker in KRaft mode, without ZooKeeper |
| confluent-kafka | 2.16 | Apache-2.0 | Maintained client, with explicit control over commits |
| psycopg | 3.3 | LGPL-3.0 | Writes the workload; used as it is, and not redistributed |
| DuckDB | as in the batch lab | MIT | See below |

Images are pinned by digest: the tags of Debezium are published again, and one changed on the day of this check. The
Python packages are an extra, so the batch lab does not install them, and it never starts a container.

**DuckDB as the sink** is adequate for what is studied here. Its transactions are durable, a killed writer leaves the
last committed state, and one consumer needs only one writer. It would not be for several consumers writing at once
(F13).

**Resources**, measured during `evaluate` on a machine with 22 threads: at most 1.3 GB of memory in total (Kafka
Connect 0.8, Kafka 0.4, PostgreSQL 0.1), and 100 MB of evidence per evaluation. The limits in the Compose file add up
to 2.3 GB. Smaller machines were not tried.

## Architecture

| Part | Module |
|---|---|
| Transactions of the store, with their overlaps | `streaming/workload.py` |
| Expected state | `streaming/reference.py` |
| Services, isolated in a Compose project | `streaming/services.py`, `infra/streaming/compose.yaml` |
| One capture, until it is provably complete | `streaming/capture.py` |
| The consumer, a process of its own | `streaming/consumer.py` |
| Effects, progress and checks in DuckDB | `streaming/sink.py` |
| Faults, observation from outside, verdict | `streaming/experiment.py` |

From the batch lab it uses the generator of orders, the comparison of states and the journal. It does not use the
oracle, the runner or the history of runs, because deliveries and logs are different things. A shared abstraction
would have to pretend that they are not. The Explorer does not know these runs yet.

### Workload

The generated orders become transactions on `orders` and `order_items`: inserts, updates, successive updates of one
row in one transaction, a value changed and changed back, a request that the client repeats, items added and removed,
and one transaction that erases several orders. The items of a new order are written with one `COPY`. Some
transactions stay open while the next one starts and commits, as concurrent sessions do.

### Ground truth

The expected state comes from the changes that the application *meant* to make, in plain Python. It does not read
PostgreSQL, Debezium or Kafka. Each capture then checks it against the tables of PostgreSQL, and is refused if they
disagree.

### The sink

| Table | Written | A second time |
|---|---|---|
| `orders`, `order_items` | By key | Harmless, once later changes were written again too |
| `order_changes` | Appended | One more row |
| `daily_revenue` | Added to, from `before` and `after` | Counted again |

All strategies use the same code for these effects. They differ only in when they confirm, and in what they
recognize.

### When is it finished?

A stream has no end, and "nothing arrived for a while" does not show that nothing is missing. So:

1. After its last transaction, the application writes to a table that nothing else uses: the fence.
2. The record of the fence must arrive in Kafka.
3. The connector is stopped. It then saves its position, which Kafka Connect does only for records that Kafka has
   confirmed. That position must have reached the fence.
4. Nobody writes to the topics any more. Their end offsets are the target of every consumer.
5. Every change of the workload must be in the log. Otherwise the capture is refused.

A consumer is done when its position is the target in every partition. Timeouts exist, but they only produce
failures. In `healthy`, the consumers already run while the source is still changing, and learn the target at the end.
The other cases read a finished log, so that all strategies get the same records in the same groups.

## Identities

| What | Identity | Limits |
|---|---|---|
| Business entity | Table and primary key | A key can be used again after a delete |
| Row version | `version`, written by the application | For the lab. Most tables do not have one |
| Record | Topic, partition, offset | Says where it is, not what it is. The same change can have two |
| Change in the source | Topic, key, LSN | Valid for one PostgreSQL cluster. See [F08](incidents/F08-cdc-replay.md#which-identifier) |
| Transaction | `txId` | Covers several changes, and PostgreSQL uses the numbers again |
| Tombstone | None | Carries the key only: no LSN, no transaction |

## Order

- **Within a partition,** Kafka keeps the order in which Debezium wrote. Records with the same key go to the same
  partition, so the changes of one row arrive in order.
- **Between partitions there is no order.** An order and its items are in different topics.
- **The LSN does not always grow within a partition.** Debezium writes transactions in the order of their commits, and
  the LSN is the position of each change. When transactions overlap, it goes back. For one row it cannot, because the
  row is locked until the transaction ends. Remembering the highest LSN is therefore right per key, and wrong per
  partition, where it would have hidden 26 of 154 changes.

## Transactions

| Transaction | Covers |
|---|---|
| Source | Changes of several rows and tables |
| Kafka, as configured here | None. Each record is on its own |
| Sink | The effects of one group of records, with the position in `checkpoint` and `resilient` |
| Offset of the group | Only itself |

**The offset in Kafka and the transaction in DuckDB are two commits.** No strategy joins them. `checkpoint` and
`resilient` keep their position in the sink instead, where it is part of the transaction. The offset in Kafka is then
information for monitoring, which may be old without doing harm.

This gives each record one *effect* in this sink. It is not exactly-once delivery: records do arrive more than once,
and an effect outside of the DuckDB transaction, such as an e-mail, would be repeated.

**The transactions of the source do not survive.** Their changes are spread over partitions, and the consumer puts
them together as they come. In a healthy run of the resilient strategy, 54 of 56 states that a reader could see were
states that the source never had, such as an order without its items. The exact figures vary with the timing. Each of
them was the correct effect of the records so far, and the last one was right. The batch lab publishes complete
states; this one does not, yet.

## Observability

The journal has the same format as in the batch lab. New are the offsets received and confirmed per partition, and what
the sink did with each record: `written`, `known offset`, `known change` or `tombstone`. After each attempt, a different
process asks Kafka for the offsets of the group and looks at the sink. The result compares both:

| `progress` | Meaning |
|---|---|
| `in step` | The sink has the effects that its progress stands for |
| `fewer effects than progress` | Something is lost, and will not be read again |
| `more effects than progress` | Something is repeated, or will be |

Lag was 0 at the end of all 28 runs. In 8 of them the data was wrong.

## Safety

- The Compose project is called `failure-lab-streaming`. Every command names it, so none can reach other containers.
  `down` removes its containers and their data, and never the evidence.
- Ports are open on `127.0.0.1` only: 35432, 39092 and 38083, or `STREAMING_POSTGRES_PORT`, `STREAMING_KAFKA_PORT` and
  `STREAMING_CONNECT_PORT`. Kafka and Kafka Connect ask for no password, so do not open them further.
- The password of PostgreSQL is generated on the first start, in a file that only its owner can read and Git ignores.
  The connector refers to it by name. A test searches the evidence for it.
- Every capture has a database, topics, a replication slot and consumer groups of its own, and removes them. An
  abandoned slot would make PostgreSQL keep its log for ever, so there is also a limit of 1 GB.

## Tests

```bash
uv run pytest tests/test_streaming_core.py                                      # no Docker, no extra
FAILURE_LAB_STREAMING=1 uv run --extra streaming pytest tests/test_streaming_live.py   # services running
```

The first group works on a real log that was recorded once, with changes that Debezium sent twice. It tests what a sink
does with these records, and does not show how Kafka behaves. The second group does. CI runs only the first one for
now.

## Limitations

- One broker, one replica, one connector, one consumer per group. Nothing here is about the loss of a broker, about
  elections or about rebalancing.
- The consumer takes its partitions itself instead of joining the group, so that a restart does not wait for a session
  to expire. What a group does in that time is F13.
- Automatic offset commits, the default of many clients, were not tested. Their damage depends on timing.
- Kafka Connect saves positions every hour here, instead of every minute. The mechanism of F08 is the same, but how
  much is sent again does not say anything about a real installation.
- Two transactions overlap at most, and the source is one session at a time otherwise.
- Tables are empty when the capture begins. Snapshots are F11.
- Around 170 records per capture. Nothing here says anything about throughput.
- Durations include the start of Python, and are not recovery objectives.

## Decisions

**Two controls, both of them common.** Confirming first and writing first are the two ways to order two commits. Each is
right for some crashes, and the lab says for which.

**`checkpoint` and `resilient` are separate strategies.** With one alone, it would not be visible that the position in
the sink solves F07 completely and does nothing for changes that Debezium repeats.

**One capture for all strategies of a scenario.** They read the same records at the same offsets, so a difference
between them cannot come from the source.

**Incident numbers stay in one sequence.** F07 follows F06, although the domain is another one. Numbers are used in
links, tests and results, and a second sequence would make "F01" ambiguous. The domain is a property of the incident:
F01 to F06 are batch, F07 to F14 are streaming.
