# F07: Consumer crash and offset commit

**Mechanisms studied:** order of two commits, at-most-once, at-least-once, progress stored with the data

Part of the optional [streaming lab](../streaming.md).

## Context

A consumer does two things that must both last: it writes to its sink, and it confirms to Kafka how far it got. These
are two commits in two systems. A deploy, a full memory or a lost machine can fall between them. After the restart the
consumer reads on, reaches the end of the log, and its lag is zero. Whether the data is right was decided by the order
of the two commits, and nothing that is usually monitored shows it.

## Hypotheses

Committed in `scenarios.py` before the first consumer was written:

1. Confirming first **loses** a group of records, if the crash comes after the confirmation and before the sink
   commits.
2. Writing first **repeats** the effects of a group, if the crash comes after the sink commits and before the
   confirmation.
3. Each of the two is right in the other cases.
4. If the next offset is part of the sink's transaction, the final state is right wherever the crash comes.
5. All of them finish with success and without lag.

## Injection

The consumer sends itself `SIGKILL` while it processes one group of 10 records, the middle one by default. It is then
started again, without any fault.

| `--case` | Killed after | `commit-first` has done | `persist-first` and the others have done |
|---|---|---|---|
| `crash-received` | The records are in memory | Nothing | Nothing |
| `crash-applied` | The effects are in an open transaction | Confirmed | Nothing |
| `crash-persisted` | The sink committed | Confirmed, written | **Written** |
| `crash-acknowledged` | Kafka confirmed | **Confirmed** | Written, confirmed |

The parent process records the exit code, `-9`. The journal ends with `fault-injected`, and the second attempt has
another process id. The offsets of the group are read from Kafka by a third party.

## Strategies

| Strategy | Order | Where it starts again |
|---|---|---|
| `commit-first` | Confirm, then write | Where Kafka says |
| `persist-first` | Write, then confirm | Where Kafka says |
| `checkpoint` | Write effects and position in one transaction, then confirm | Never after the position in the sink |
| `resilient` | The same, and it recognizes changes ([F08](F08-cdc-replay.md)) | The same |

Records that the sink already has are read again if Kafka is behind, and skipped by their offset.

## Reproduce

```bash
uv run --extra streaming failure-lab streaming compare consumer-crash
uv run --extra streaming failure-lab streaming compare consumer-crash --case crash-persisted --kill-group 3
```

## Results

Seed 42, 20 orders: 59 transactions, 154 changes, 168 records. All 16 runs reported success, with a lag of 0.

| Killed after | `commit-first` | `persist-first` | `checkpoint` | `resilient` |
|---|---|---|---|---|
| `received` | right | right | right | right |
| `applied` | **10 changes lost, revenue -365.91** | right | right | right |
| `persisted` | right | **10 changes applied twice, revenue +365.91** | right | right |
| `acknowledged` | **10 changes lost, revenue -365.91** | right | right | right |

The group that was interrupted had 10 records, and each was a change: 4 of orders and 6 of items. Kafka lost none of
them. What was lost is their effect in the sink: 12 rows of four tables were missing or wrong. Applied twice, the 6
changes of items did no harm, because items are written by key, and the 4 of orders were counted twice.
[Records, changes and rows](../streaming.md#records-changes-and-rows-are-different-units) are counted separately.

What the sink and Kafka said right after the crash, before the restart:

| Killed after | `commit-first` | `persist-first` | `checkpoint`, `resilient` |
|---|---|---|---|
| `applied` | Fewer effects than progress | In step | In step |
| `persisted` | In step | More effects than progress | In step |
| `acknowledged` | Fewer effects than progress | In step | In step |

- **Exposure:** after the restart, 9 of 17 states that readers of `commit-first` could see were wrong, and 10 of 19 for
  `persist-first`. None were for the other two. The data was still right at the moment of the crash.
- **Detection:** the consumer noticed nothing. Checks on the sink, which are not part of any strategy, would have
  noticed both kinds of damage in these runs, but [not always](#what-the-checks-cannot-see).
- With seed 7, the same strategies failed in the same cases, with 1,296.61 too little or too much.

### Hypotheses that were refuted

With groups of one record, killed at the first one, hypotheses 1 and 2 were **refuted** in all three cases that they
predict as wrong. The record created an item, which is written by key. Writing it twice changed nothing, and its loss
was repaired by a later change of the same item. Until then, 30 of 168 states of `commit-first` were wrong.

```bash
uv run --extra streaming failure-lab streaming compare consumer-crash --group-size 1 --kill-group 1
```

So the order of the commits decides *whether* a record is lost or repeated. What that does to the data depends on the
effect. Writing by key hides the error, and here it did not remove it for the history and the revenue.

### What the checks cannot see

Four checks look at the sink alone: gaps and repetitions in the versions of an order, orders against their items, and
revenue against paid orders. To see how far they reach, `failure-lab streaming detection` leaves out each of the 154
changes in a recorded log once, and then writes each twice once. **This is a simulation** on real records, without
Kafka:

| | Harmless | Wrong and noticed | Wrong and unnoticed |
|---|---:|---:|---:|
| One change lost | 24 | 103 | **27** |
| One change written twice | 92 | 62 | 0 |

The 27 are mostly the last change of an order, since nothing in the sink says that there should be one more, and items
that stay behind when their order is deleted. One of them was confirmed with a real crash: wrong, successful, no lag, and
no check failed. A [reconciliation with the source](../streaming.md#reconciliation) finds this one, and 25 of the 27.

```bash
uv run --extra streaming failure-lab streaming compare consumer-crash --case crash-applied --group-size 1 --kill-group 81
```

## Learnings

- **Zero lag means that everything was confirmed.** It does not mean that anything was written.
- **Neither order is safe, only differently unsafe.** Which one is better depends on whether losing or repeating is
  cheaper, and on whether the effects can be repeated.
- **The restart does the damage,** as in [F04](F04-partial-write.md). Until then the data was old, and right.
- **Repetition leaves traces, and loss often does not.** That is a reason to prefer writing first where nothing better is
  available.
- **The position belongs to the data.** The transaction that makes the effects visible must also move the position.
  This works because both are in DuckDB. A sink without transactions would need something else.

## Not covered

Several consumers, rebalancing, automatic commits, Kafka transactions, a sink that dies and comes back, and records that
always fail.
