# Roadmap

Version 0.2.0 completes the first part of the streaming lab, and the first part of the lakehouse lab is in development for
0.3.0. Nothing else on this page exists yet. It says which questions come next, not when they will be answered. The method stays the same: a hypothesis first, an injected fault, a ground truth that the system never sees, and a report that also says
what did not work.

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
- [F16](incidents/F16-concurrent-writers.md): writers that meet, and [when they give up](incidents/F16-concurrent-writers.md#with-an-end)
- [F17](incidents/F17-rollback-time-travel.md): a table that goes back, and is asked for its past
- [F19](incidents/F19-orphan-files-expiration.md): snapshots that are expired, and files that are deleted

Still open:

| | Question |
|---|---|
| F18 Schema and partition evolution | What do old files mean after a change, compared with the versioned contract of [F05](incidents/F05-schema-drift.md)? |

Questions that these incidents left open: commits to several tables, a loss of power, object storage, catalogs that are
servers, engines other than PyIceberg, and writers that produce delete files. The [backlog](backlog.md) has them with
smaller ones. The Explorer does not show this lab yet.

## Smaller ideas

- Checks on the distribution of values, against undeclared changes of meaning
- A workflow to resolve events in conflict
