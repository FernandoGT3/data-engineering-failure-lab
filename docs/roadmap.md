# Roadmap

Version 0.2.0 completes the first part of the streaming lab, and the first part of the lakehouse lab is in development
for 0.3.0. What is called open on this page does not exist yet. It says which questions come next, not when they will be
answered. The method stays the same: a hypothesis first, an injected fault, a ground truth that the system never sees,
and a report that also says what did not work.

## Phase 6: Streaming and CDC Failure Lab

*What does "recovered" mean for a pipeline that never finishes?*

[The first part is complete](streaming.md), with real PostgreSQL, Debezium and Kafka on one machine:

- [F07](incidents/F07-offset-commit.md): a consumer that dies between its sink and its offset
- [F08](incidents/F08-cdc-replay.md): offsets that are moved back, and changes that Debezium sends again
- [F09](incidents/F09-source-transactions.md): what readers see while a transaction is spread over partitions
- [F10](incidents/F10-deletes.md): deletes, tombstones, and keys that are used again
- [F11](incidents/F11-snapshot.md): snapshots that overlap with changes, or are taken twice

Still open. The numbers are reserved, and the numbering stays one sequence:

| | Question |
|---|---|
| F12 CDC schema evolution | What do records from before a change of the schema mean after it? |
| F13 Consumer rebalancing | Who writes a partition while its owner changes? |
| F14 Consumer lag and backpressure | When does being late become losing data? |

Questions that F09 to F11 left open: several consumers that write or publish together, a changing number of partitions,
compacted topics, commits at almost the same time, and how long a sink has to remember what it has seen.

## Phase 7: Lakehouse Reliability Lab

*Which of these guarantees does a table format give, and which does it only seem to give?*

[The first part](lakehouse.md) has real Apache Iceberg tables, on one machine:

- [F15](incidents/F15-interrupted-commit.md): a writer that dies during a commit
- [F16](incidents/F16-concurrent-writers.md): writers that meet, and [when they give
  up](incidents/F16-concurrent-writers.md#with-an-end)
- [F17](incidents/F17-rollback-time-travel.md): a table that goes back, and is asked for its past
- [F18](incidents/F18-schema-partition-evolution.md): columns and partitions that change, [compared with
  F05](incidents/F18-schema-partition-evolution.md#compared-with-f05)
- [F19](incidents/F19-orphan-files-expiration.md): snapshots that are expired, and files that are deleted
- A [contract](lakehouse.md#the-memory-of-a-table) for what a table remembers, and a [second
  reader](lakehouse.md#a-second-reader-of-the-metadata) of the metadata

Questions that these incidents left open: commits to several tables, a loss of power, object storage, catalogs that are
servers, engines other than PyIceberg, writers that produce delete files, and partitions by time. The
[backlog](backlog.md) has them with smaller ones.

### What 0.3.0 has to show

Nothing of this lab is released. Before it is, on the very commit that gets the tag:

| | How it is shown |
|---|---|
| Every documented result can be repeated | `lakehouse evaluate`, `trial all` and `races` with PostgreSQL, and the first two with SQLite, in a new clone. Each cell of the main matrix and of the trials ends as documented |
| Nothing that was released has changed | The 60 experiments of batch and the 92 of streaming end as before |
| The lab judges correctly | Both readers agree wherever nothing else was asked for, and each mutation of the checks is noticed by a test |
| The Explorer says what the evidence says | `undocumented` finds nothing, the tests of the pages pass, and `check-export` finds nothing private |
| CI shows it | The three jobs of the lakehouse lab become required for `main` |
| A new machine can start every lab | The image of Debezium [lasts longer than a night](limitations.md#streaming). Today it does not, also for 0.2.0 |
| It is optional | The core works without the extra, and the suite without it and without Docker |
| What is not known is said | Refuted hypotheses, results without a hypothesis, and limitations are in the documentation |
| The public demo is decided | Whether it shows this lab is a decision of its own. It adds 414 runs and about 9 MB to the site |
| The numbers of the backlog are confirmed | In the external list, LH-13 and later |

## Smaller ideas

- Checks on the distribution of values, against undeclared changes of meaning
- A workflow to resolve events in conflict
