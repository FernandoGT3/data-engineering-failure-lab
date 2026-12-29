# Roadmap

Except for the first two streaming incidents, none of this exists yet. It says which questions come next, not when they
will be answered. The method stays the
same: a hypothesis first, an injected fault, a ground truth that the system never sees, and a report that also says
what did not work.

## Phase 6: Streaming and CDC Failure Lab

*What does "recovered" mean for a pipeline that never finishes?*

[Started](streaming.md), with real PostgreSQL, Debezium and Kafka on one machine:

- [F07](incidents/F07-offset-commit.md): a consumer that dies between its sink and its offset
- [F08](incidents/F08-cdc-replay.md): offsets that are moved back, and changes that Debezium sends again

Still open. The numbers are reserved, and the numbering stays one sequence:

| | Question |
|---|---|
| F09 Partitioning and out-of-order events | What may a reader see while the changes of one transaction are spread over partitions? What happens when the number of partitions changes? |
| F10 Deletes and tombstones | What is left of a deleted row after compaction, and can it come back? |
| F11 Snapshot and streaming consistency | Where do a snapshot and the changes during it overlap, or leave a gap? |
| F12 CDC schema evolution | What do records from before a change of the schema mean after it? |
| F13 Consumer rebalancing | Who writes a partition while its owner changes? |
| F14 Consumer lag and backpressure | When does being late become losing data? |

The oracle judges a complete log for now, or a part of it whose end is known. Judging a moment of the source is part of
F09.

## Phase 7: Lakehouse Reliability Lab

*Which of these guarantees does a table format give, and which does it only seem to give?*

- Apache Iceberg tables
- Snapshots and time travel as tools of recovery
- Schema evolution, compared with the versioned contract of [F05](incidents/F05-schema-drift.md)
- Partition evolution
- Failures during a write, and during a commit
- Recovery and consistency of tables, also across several of them

## Smaller ideas

- Checks on the distribution of values, against undeclared changes of meaning
- A workflow to resolve events in conflict
