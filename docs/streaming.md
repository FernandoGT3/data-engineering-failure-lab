# Streaming and CDC lab

Optional and experimental, since version 0.2.0. The public demo shows its recorded results, and runs none of it.

```
PostgreSQL → Debezium → Kafka → consumer → DuckDB → validation
```

The batch lab delivers files. Some failures do not exist there: an offset that is confirmed at the wrong moment, a log
that is read again, a change that arrives twice at different positions. Kafka, Kafka Connect, Debezium and PostgreSQL
are therefore real here. The faults are a `SIGKILL` to the consumer, a `SIGKILL` to Kafka Connect, offsets that are
really moved in Kafka, and records that Kafka really deletes.

| Incident | Scenario | Question |
|---|---|---|
| – | `healthy` | Does the sink end up equal to the source, with nothing broken? |
| [F07](incidents/F07-offset-commit.md) | `consumer-crash` | What does a crash between the sink and the offset cost? |
| [F08](incidents/F08-cdc-replay.md) | `cdc-replay` | How can a repeated change be recognized? |
| [F09](incidents/F09-source-transactions.md) | `source-transactions` | What may readers see while a transaction is spread over partitions? |
| [F10](incidents/F10-deletes.md) | `deletes` | Can a deleted row come back, or a living one disappear? |
| [F11](incidents/F11-snapshot.md) | `snapshot` | Where do a snapshot and the changes around it overlap, or leave a gap? |

## The short answer

92 runs, of 16 cases with up to 8 strategies. In all of them the lag was 0 at the end. **26 reported success and left
wrong data.** 89 hypotheses held, and 3 were [refuted](incidents/F11-snapshot.md#results).

| Strategy | What it adds | Where it was wrong or incomplete |
|---|---|---|
| `commit-first` | – | Crashes, replays, repeated snapshots, lost records |
| `persist-first` | – | The same, after other crashes |
| `checkpoint` | The offset is part of the sink's transaction | Changes that Debezium sends again, repeated snapshots, lost records |
| `resilient` | Changes are recognized by their position in the source | Repeated snapshots, lost records |
| `complete` | Source transactions appear as a whole | Snapshots and lost records, **and it said so** |
| `ordered` | In the order of their commits | Lost records, **and it said so** |

## Run it

You need Docker Engine 25 and Compose 2.20.2 or later, and about 1 GB of disk for three images.

```bash
uv sync --locked --extra streaming
uv run --extra streaming failure-lab streaming up         # under a minute, once the images are there
uv run --extra streaming failure-lab streaming compare healthy
uv run --extra streaming failure-lab streaming compare consumer-crash
uv run --extra streaming failure-lab streaming compare source-transactions
uv run --extra streaming failure-lab streaming compare deletes
uv run --extra streaming failure-lab streaming compare snapshot
uv run --extra streaming failure-lab streaming evaluate   # everything: 92 runs, two or three minutes
uv run failure-lab report                                 # and look at them in the Explorer
uv run --extra streaming failure-lab streaming down
```

`--seed`, `--orders`, `--group-size` and `--kill-group` change an experiment, and `--case` selects one. Exit codes are
[those of the other commands](cli.md): 0 if every result is the documented one, 3 if one is not. A hypothesis that was
refuted stays refuted in the output, "as documented". `evaluate` writes `reports/streaming/results.md` and
`results.json`.

The evidence is under `artifacts/streaming/<capture>/`:

| File | Content |
|---|---|
| `workload.jsonl` | What the application meant to change, in the order of the commits |
| `log.jsonl` | Every record of the topics, complete, as Debezium wrote it |
| `point-*.json` | A position in the log, and what PostgreSQL contained exactly there |
| `capture.json` | Versions, names of the images, end offsets, and the proof that the capture is complete |
| `identities.json` | [Which identifiers work](incidents/F08-cdc-replay.md#which-identifier) on this log |
| `runs/<case>--<strategy>/journal.jsonl` | Each step of the consumer, with offsets received and confirmed |
| `runs/<case>--<strategy>/result.json` | Attempts, exit codes, lag, progress, divergences, verdict |
| `runs/<case>--<strategy>/sink.duckdb` | The sink itself |

Nothing deletes it by itself. See [resources](#resources-and-retention).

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

The images of PostgreSQL and Kafka are pinned by digest, so nobody gets another one without noticing. That of Kafka
Connect is [made here](#the-image-of-kafka-connect).

The Python packages are an extra, so the batch lab does not install them, and it never starts a container.

**DuckDB as the sink** is adequate for what is studied here. Its transactions are durable, a killed writer leaves the
last committed state, and one consumer needs only one writer. It would not be for several consumers writing at once
(F13).

## The image of Kafka Connect

`failure-lab streaming up` builds it from
[`infra/streaming/connect.Dockerfile`](../infra/streaming/connect.Dockerfile), which takes some seconds the first time.
Until version 0.2.0, the lab used `quay.io/debezium/connect`, pinned by digest. **That registry deletes an image when it
builds the tag again, which it does almost every night.** On 2026-12-30, none of the last five digests that `3.8.0.Final`
had had before existed any more, among them that of 0.2.0.

| Part | From | Fixed by |
|---|---|---|
| Kafka, Kafka Connect, Java, Alpine Linux | [`apache/kafka:4.4.0`](https://hub.docker.com/r/apache/kafka), the image that the broker uses | Digest |
| The connector and its three libraries | [Maven Central](https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/3.8.0.Final/), as Debezium publishes it | SHA-256. The build stops if it is another file |
| Settings of the worker | The same Dockerfile | Git |

**Why this lasts longer.** Maven Central does not change or delete what was published. Docker Hub keeps a digest whose
tag has moved on: on 2026-12-30, it still had all of seven digests that `postgres:17-alpine` had had since January. The
broker comes from there as well, so the image adds no registry that the lab did not need. It is a habit of these
services and not a promise to this project, so a copy (`docker save`) is still a good idea for anybody who has to
repeat an experiment in years.

**What ran.** The name of the image is `failure-lab-connect:` and the start of the SHA-256 of that Dockerfile, and
`capture.json` has it. A changed file is another image, and never the old one under the same name. The file is the only
thing that the build gets from your machine. It contains no password: the worker reads it from its environment.

**No image is published.** GitHub's registry was considered. It would save some seconds, and add an account that has to
exist, a package with software of others to look after, and nothing that lasts longer than its parts.

**The same as before?** The 110 libraries of Kafka and the 20 files of the connector are the same, byte by byte. So are 134
of the 138 settings of the worker. The other four:

| Setting | Until 0.2.0 | Now |
|---|---|---|
| `offset.flush.interval.ms` | **60,000**, although this lab asked for an hour | 3,600,000 |
| `plugin.path` | `/kafka/connect`, with 14 connectors | `/opt/connect-plugins`, with one |
| `rest.advertised.host.name`, `.port` | The address of the container | Not set. Only several workers would use it |

The first one was a **mistake of the lab**. The old image had a variable of its own for this setting, and replaced ours by
its default. Nobody noticed, and the documentation said an hour. It made no difference to any evidence: how much was
sent again was the same in every capture of a case, except for one of F11, in which more rows had left before the crash.
A test now reads the settings that the worker really uses.

The 92 experiments ended as before, with the hour and with the minute. What changed from capture to capture had done so
[before](#what-can-differ-from-one-capture-to-the-next). A change [at the very position of a
snapshot](incidents/F11-snapshot.md#a-change-at-the-very-position-of-a-snapshot) seems to be more common: it was in both
matrices with this image, and in none of the last four with the old one.

**To change a version,** read the release notes of Debezium for the versions of Kafka that it was tested with, and then:

```bash
V=3.8.0.Final
A=https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/$V/debezium-connector-postgres-$V-plugin.tar.gz
curl -fsSLO $A && curl -fsSLO $A.asc && gpg --verify *.asc && sha256sum *.tar.gz
docker buildx imagetools inspect apache/kafka:4.4.0 --format '{{.Manifest.Digest}}'
```

Releases of Debezium are signed with the key `F01F 864A BD9A D456 8F8C B744 D420 4D74 8DCD C40D`, the same since at least
version 1.0. Put the hash and the digest into the Dockerfile, the digest also into `compose.yaml`, run `streaming
evaluate`, and compare the results with the documented ones before anything else.

**Version 0.2.0** stays as it was released, so its own references are broken, and a new clone of that tag cannot start
the streaming lab. The maintainer keeps a copy of the old image. With it, and with one changed line, the 92 experiments of
the tag ended as documented on 2026-12-30.

### What can differ from one capture to the next

Outcomes, exit codes, lost and repeated changes and the amounts are the same each time, with
[one exception](incidents/F11-snapshot.md#a-change-at-the-very-position-of-a-snapshot). These are not:

- Positions in the log of PostgreSQL, transaction numbers and names
- In `healthy`, how often readers looked, because they read while the source is still changing. So also what they saw
  and how much `ordered` held back
- How many rows of a snapshot had left before the crash

## Architecture

| Part | Module |
|---|---|
| Transactions of the store, with their overlaps | `streaming/workload.py` |
| Expected state | `streaming/reference.py` |
| Services, isolated in a Compose project | `streaming/services.py`, `infra/streaming` |
| One capture, until it is provably complete | `streaming/capture.py` |
| The consumer, a process of its own | `streaming/consumer.py` |
| Effects, progress and checks in DuckDB | `streaming/sink.py` |
| Whole transactions and snapshots, on top of it | `streaming/transactions.py` |
| Comparison with PostgreSQL | `streaming/reconciliation.py` |
| Which loss or repetition is noticed by whom | `streaming/detection.py` |
| What the Explorer shows | `streaming/evidence.py` |
| Old sinks | `streaming/retention.py` |
| Faults, observation from outside, verdict | `streaming/experiment.py` |

From the batch lab it uses the generator of orders, the comparison of states and the journal. It does not use the
oracle, the runner or the history of runs, because deliveries and logs are different things. A shared abstraction
would have to pretend that they are not. The Explorer shows both, in separate parts of its navigation.

### Workload

The generated orders become transactions on `orders` and `order_items`: inserts, updates, successive updates of one
row in one transaction, a value changed and changed back, a request that the client repeats, items added and removed,
and one transaction that erases several orders. The items of a new order are written with one `COPY`. Some
transactions stay open while the next one starts and commits, as concurrent sessions do. F10 adds deletes, keys that are
used again and keys that change. F11 adds data from before the connector.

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

All strategies use the same code for these effects. They differ only in when they confirm, in what they recognize, and
in how long they wait.

### When is it finished?

A stream has no end, and "nothing arrived for a while" does not show that nothing is missing. So:

1. After its last transaction, the application writes to a table that nothing else uses: the fence.
2. The record of the fence must arrive in Kafka.
3. The connector is stopped, and in this setup it saves its position then. The lab does not rely on that: it asks Kafka
   Connect for the saved position, which must have reached the fence.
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
| The same, with transaction metadata | `txId`, table, position in the transaction | The same limit |
| Transaction | `txId`, and the LSN of its commit for the order | PostgreSQL uses the numbers again |
| Row of a snapshot | Snapshot LSN, table, key | Means something only within that snapshot. See [F11](incidents/F11-snapshot.md) |
| Tombstone | None | Carries the key only: no LSN, no transaction. See [F10](incidents/F10-deletes.md) |

**No identity here is universal.** A source that is restored or created again gives the same identities to other
changes. That was [measured](incidents/F08-cdc-replay.md#a-source-that-was-made-again): `resilient` then ignored 97 of
126 real changes without a sign. Contradictions that a sink can see are kept as evidence, and are never resolved by a
guess.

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
| Sink | The effects of one group of records, with the position in all strategies except the first two |
| Offset of the group | Only itself |

**The offset in Kafka and the transaction in DuckDB are two commits.** No strategy joins them. From `checkpoint` on, the
position is kept in the sink instead, where it is part of the transaction. The offset in Kafka is then information for
monitoring, which may be old without doing harm.

### Words that are not synonyms

| | Means | Here |
|---|---|---|
| Local atomicity | Effects of one commit become visible together, or not at all | Every commit of DuckDB, in all strategies. It says nothing about *which* effects belong together |
| Transactional consistency | Readers see whole transactions of the source, in an order that it had | `ordered`, under [conditions](incidents/F09-source-transactions.md#what-is-guaranteed-and-by-what). `complete` gives only the first half |
| At-least-once delivery | Every record arrives, some more than once | What Kafka and Debezium give, as long as records are not deleted first |
| Idempotent processing | A record that arrives again has no second effect | `resilient`, `complete` and `ordered`, within the limits of the identities |
| Transactional checkpoint | Effects and position are committed together | From `checkpoint` on. It does **not** make processing idempotent: a copy at a new offset is news |
| Exactly-once | Each change has one effect, from end to end | **Not claimed.** It is an effect in one DuckDB file, for the faults that were injected. An e-mail sent by a consumer would be repeated |

### What readers see

The transactions of the source do not survive the way through Kafka. In a healthy run of the record strategies, nearly
all states that a reader could see were ones that the source never had, such as an order without its items: 74 of 76 for
`resilient`. Each was the correct effect of the records so far, and the last one was right. `complete` and `ordered`
publish whole transactions, and only `ordered` always shows a state of the source.
[F09](incidents/F09-source-transactions.md) has the price and the conditions.

## Reconciliation

Four parties can notice that something is wrong, and it matters which of them exist outside of a laboratory:

| Who | Knows | In production? |
|---|---|---|
| The consumer | What it received, and what was announced | Yes |
| Checks of the sink | Whether the sink agrees with itself | Yes |
| **Reconciliation** | What PostgreSQL contains at one position of its log | Yes, for a price |
| The reference of the lab | What the application meant to do | **No.** It judges, and no strategy or check can see it |

A comparison needs both sides at the same moment. The lab creates a temporary replication slot, which gives a position
in the log together with a snapshot of the tables exactly there. PostgreSQL then calculates signatures, and the sink
calculates the same ones when it is at that position: `ordered` can do that while it reads, right before it publishes
the first later transaction. The others never stand at such a position. In no run did one of them show the state that
PostgreSQL had in the middle, so a comparison during the stream would only have given false alarms. They can be
compared when nothing is written any more.

How far each method reaches was measured with `failure-lab streaming detection`, a **simulation** on a real log: each
of 154 changes lost once, and written twice once.

| Noticed by | Bytes from the source | Of 130 harmful losses | Of 62 harmful repetitions | Of the 27 losses that the sink's checks miss |
|---|---:|---:|---:|---:|
| Checks of the sink | 0 | 103 | 62 | – |
| Counts of rows | 37 | 70 | 0 | 12 |
| Totals of amounts | 127 | 15 | 15 | 9 |
| Checksum of each table | 72 | 88 | 0 | 25 |
| Keys | 2,175 | 70 | 0 | 12 |
| Content, a hash of each row | 4,543 | 88 | 0 | 25 |
| Highest version of each order | 306 | 48 | 45 | 15 |
| Nobody | | 2 | 0 | |

- **No method is enough alone.** A comparison of rows sees nothing of a history or a total that was counted twice.
- **A checksum notices as much as all rows, and sends 72 bytes.** It says that something is wrong, and not where.
- **Bytes sent are not the cost.** For a checksum, PostgreSQL still reads and hashes every row of the table, and so does
  the sink. Only the network is spared. What the calculation costs on large tables was not measured.
- **Counts miss many losses:** all updates.
- Two losses were noticed by nobody. They were changes in a history that the source does not keep.

The limits: it reads the whole table, which costs more the larger it is. It needs a role that may use replication. It
compares the present, so an error that a later change repaired is not found. And it does not repair anything.

## Observability

The journal has the same format as in the batch lab. New are the offsets received and confirmed per partition, and what
the sink did with each record: `written`, `known offset`, `known change` or `tombstone`. After each attempt, a different
process asks Kafka for the offsets of the group and looks at the sink. The result compares both:

| `progress` | Meaning |
|---|---|
| `in step` | The sink has the effects that its progress stands for |
| `fewer effects than progress` | Something is lost, and will not be read again |
| `more effects than progress` | Something is repeated, or will be |

A result keeps these apart, because each can be good while another is bad:

| | Where |
|---|---|
| The process ended well | `exit_code`, `reported_success` |
| Everything was read | `lag` |
| Nothing is known to be missing or contradictory | `unproven` |
| The final data is right | `integrity_status` |
| Changes of orders lost or repeated | `order_changes_lost`, `order_changes_repeated` |
| Records read twice, or sent twice | `received_again`, `known offset`, `known change` |
| What readers saw on the way | `views`: wrong, torn, never in the source |
| Who would have noticed | `failed_checks`, `reconciliation` |
| What it cost to wait | `held_back` |

Exit code 4 of a consumer means: everything was read, and it is not complete.

### Records, changes and rows are different units

| Unit | What it is | In the capture of `consumer-crash` |
|---|---|---:|
| Record | One message at one offset of Kafka: a change, a tombstone, or a boundary of a transaction | 168 in the topics of the tables, 14 of them tombstones |
| Change | One row that one transaction of PostgreSQL wrote. It may arrive as several records | 154 |
| Order change | A change of `orders`, not of `order_items`. Only these have a history and revenue | 62 |
| Row | A line of a table of the sink. Many changes may end in one row, or in none | 20 orders |

"Received again" counts records, "lost" and "repeated" count order changes, and differences with the reference count
rows. One lost change can make three rows wrong, and a change that is applied twice can leave all of them right.

### What repeats exactly, and what does not

| Same in every run with the same options | Depends on timing |
|---|---|
| Changes, transactions and their content | Offsets between topics, positions in the log of PostgreSQL |
| Outcome, exit code and lag of every documented case | Durations |
| Lost and repeated changes, revenue, and every difference with the reference | In `healthy`, whose consumers read while the source writes: how many states were seen or torn, and how many changes waited |
| – | In `snapshot-repeated`, the revenue of `resilient`: +7,462.57 or +7,477.33, [wrong either way](incidents/F11-snapshot.md#a-change-at-the-very-position-of-a-snapshot) |
| What was held back, in changes and transactions, except in `healthy` | The same in bytes, by about 1%, because internal numbers have other digits |

Three evaluations of the 92 experiments, one of them in another checkout, agreed on the left side field by field. Tests
and hypotheses only use the left side, and bounds such as "none" or "at least one" for the right side.

## Safety

- The Compose project is called `failure-lab-streaming`. Every command names it, so none can reach other containers.
  `down` removes its containers and their data, and never the evidence.
- Ports are open on `127.0.0.1` only: 35432, 39092 and 38083, or `STREAMING_POSTGRES_PORT`, `STREAMING_KAFKA_PORT` and
  `STREAMING_CONNECT_PORT`. Kafka and Kafka Connect ask for no password, so do not open them further.
- The password of PostgreSQL is generated on the first start, in a file that only its owner can read and Git ignores.
  The connector refers to it by name. A test searches the evidence for it.
- Every capture has a database, topics, a replication slot and consumer groups of its own, and removes them. An
  abandoned slot would make PostgreSQL keep its log for ever, so there is also a limit of 1 GB.

## Resources and retention

Measured during `evaluate`, on a machine with 22 threads: at most 1.4 GB of memory in total (Kafka Connect 0.9, Kafka
0.5, PostgreSQL 0.1). The limits in the Compose file add up to 2.3 GB. Smaller machines were not tried,
except for the runners of GitHub.

| | Size | Can be made again? |
|---|---:|---|
| Images | 0.8 GB | Yes. Two are pinned by digest, and [one is made here](#the-image-of-kafka-connect) |
| Containers and their data | – | `down` removes them. Nothing in them is evidence |
| One evaluation, sinks | 30 MB | The state yes, from the log |
| One evaluation, everything else | 10 MB | **No.** Logs, journals and results are the evidence |

A sink used to take 4 MB, almost all of it empty blocks. With smaller blocks it takes 0.3 MB. For older runs there is a
command, which only says what it would do unless it is told to do it:

```bash
uv run --extra streaming failure-lab streaming prune
uv run --extra streaming failure-lab streaming prune --keep 10 --apply
```

It removes `sink.duckdb` and nothing else, and leaves a note. It never touches the newest captures (5, or `--keep`), a
run without a result, a run whose result is not the documented one, or anything outside of the evidence directory.
Logs, journals and results stay, so every statement can still be checked. It does nothing in Docker. To free the
images, name them: `docker image rm` with the names in `infra/streaming/compose.yaml`. Commands such as
`docker system prune` would also remove what belongs to others.

## Tests

```bash
uv run pytest tests/test_streaming_core.py tests/test_streaming_transactions.py    # no Docker, no extra
FAILURE_LAB_STREAMING=1 uv run --extra streaming pytest tests/test_streaming_live.py   # services running
```

The first group works on real logs that were recorded once, with changes that were sent twice, snapshots that were
interrupted, and two clusters. It delivers them in orders that Kafka allows, and tests what a sink does. It does not
show how Kafka behaves. The second group does.

CI runs both, and the whole evaluation, in jobs of their own. They get the images, start the services, wait for
their health checks, and remove them at the end. The other jobs have neither the services nor the clients.

## Limitations

- One broker, one replica, one connector, one consumer per group. **Nothing is claimed about several brokers or several
  consumers**: not about the loss of a broker, elections, rebalancing, or consumers that publish together.
- **Nothing is claimed about compacted topics.** Topics keep every record here.
- **No identity of a change is universal.** The log position and the transaction number belong to one PostgreSQL cluster
  and one history of it. After it is made again, restored or replaced, they can stand for other changes. In a
  [simulation](incidents/F08-cdc-replay.md#a-source-that-was-made-again), `resilient` ignored 97 of 126 real changes.
- The consumer takes its partitions itself instead of joining the group, so that a restart does not wait for a session
  to expire. What a group does in that time is F13.
- Automatic offset commits, the default of many clients, were not tested. Their damage depends on timing.
- Kafka Connect is told to save its positions every hour (`offset.flush.interval.ms`). [Its default is every
  minute](https://kafka.apache.org/41/generated/connect_config.html). How much is sent again in F08, F10 and F11 follows
  from this setting, from the version, and from the moment of the crash. It is not how Kafka Connect or Debezium behave in
  general, and with `exactly.once.source.support`, which was not tested, records and positions are written together.
- Two transactions overlap at most, and the source is one session at a time otherwise. Commits at almost the same time,
  whose order PostgreSQL does not promise to readers, were not tested.
- A few hundred records per capture. Nothing here says anything about throughput, or about transactions and snapshots
  that are large.
- What `ordered` promises has [conditions](incidents/F09-source-transactions.md#what-is-guaranteed-and-by-what).
- What a sink remembers to recognize copies grows for ever. Nothing here says when it may forget.
- Durations include the start of Python, and are not recovery objectives.

## Decisions

**Two controls, both of them common.** Confirming first and writing first are the two ways to order two commits. Each is
right for some crashes, and the lab says for which.

**`checkpoint` and `resilient` are separate strategies.** With one alone, it would not be visible that the position in
the sink solves F07 completely and does nothing for changes that Debezium repeats.

**One capture for all strategies of a scenario.** They read the same records at the same offsets, so a difference
between them cannot come from the source.

**Transactions are put together in the sink, and not in memory.** What waits must survive a crash together with the
offsets that say it was read. The alternative, not to confirm offsets until a transaction is complete, does not work:
transactions overlap, so there may never be a position where none is open.

**`complete` and `ordered` are separate strategies.** With one alone it would not be visible that whole transactions and
states of the source are different things.

**Refuted hypotheses are not rewritten.** The code has what was expected and, next to it, what happened instead.

**Reconciliation is not a strategy.** It would be easy to repair a sink from the source whenever they differ. That would
hide which strategy is right, and in production it would hide the cause.

**Incident numbers stay in one sequence.** F07 follows F06, although the domain is another one. Numbers are used in
links, tests and results, and a second sequence would make "F01" ambiguous. The domain is a property of the incident:
F01 to F06 are batch, F07 to F14 are streaming.
