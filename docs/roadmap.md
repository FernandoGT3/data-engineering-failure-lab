# Roadmap

None of this exists yet. It says which questions come next, not when they will be answered. The method stays the
same: a hypothesis first, an injected fault, a ground truth that the system never sees, and a report that also says
what did not work.

## Phase 6: Streaming and CDC Failure Lab

*What does "recovered" mean for a pipeline that never finishes?*

- Kafka and Debezium as the systems under test, on one machine
- Continuous processing instead of batches
- Checkpoints and offsets: what is lost or repeated if they are committed at the wrong moment
- Replay of a topic, or of a part of it
- Duplication and ordering, within a partition and across partitions
- Consumers that fail, and what they find when they come back

The oracle needs a new definition first. There is no final state to compare, so it has to judge a moment in time.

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
