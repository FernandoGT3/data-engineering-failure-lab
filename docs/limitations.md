# Known limitations

This is an experimental laboratory. It has never processed production data, and is not validated as
infrastructure.

## Scope

- One writer per run, on one machine. Several experiments can run at once, but the results say nothing about
  concurrent writers to one database, distributed systems or exactly-once delivery.
- Verified on Linux with Python 3.12 only. Interruptions use POSIX signals, so Windows is not supported.
- The lab runs from a source checkout, not from an installed wheel.
- All data is synthetic: one domain, one event type, small volumes.

## The resilient strategy

- It withstood most of the cases tested here. That is not a general guarantee.
- It ends up **wrong** after a change of meaning that the producer does not declare
  ([F05](incidents/F05-schema-drift.md)). None of the checks implemented here detected that change. Checks of
  other kinds, which were not tried, might.
- It cannot bring back a batch that never arrives ([F03](incidents/F03-partial-delivery.md)). It reports it.
- Atomic publication works because data and checkpoint share one database.
- A refused batch holds back all publications until a valid copy arrives.
- It trusts the manifest and the calendar. What the producer leaves out of them goes unseen.
- Events that contradict each other are reported, but only once both versions have arrived. Consumers may have
  read the wrong one by then. Which one is right is for a person to decide, and there is no workflow for it.
- Every publication copies the consumer tables, and the quarantine is recomputed from the full history. Both
  are fine at laboratory scale only.

## Measurements

- Durations are single measurements on one machine. They are not benchmarks and not recovery objectives.
- Arrival times come from a simulated clock.
- A test that found nothing says something about these incidents and these tests, not about dbt.

## Evidence

- Traces and timelines are reconstructed from a journal, not observed live.
- If an attempt dies unobserved, the moment of its death is unknown, and is shown as unknown.
- A run records the first 50 divergences in full, and only counts the others.

## Streaming

The optional streaming lab has [limitations of its own](streaming.md#limitations). In short: one broker, one consumer
per group, and a small log with a known end. Its identities are valid for one PostgreSQL cluster. Only one of its
strategies always shows states that the source had, and that one stops for good if a record is missing. Nothing in it is
exactly-once from end to end.

**The image of Debezium cannot be pinned for long.** Its registry [deletes the old image](streaming.md#technologies)
whenever it builds the tag again, which is almost every night. So a new clone, CI and the publication of the demo fail
after that, until somebody changes the digest. What would last is an image made here, from the official one of Kafka and
the connector from Maven Central, checked by its hash. That changes a laboratory that is released, and is not decided.

## Lakehouse

The optional lakehouse lab has [limitations of its own](lakehouse.md#limitations) as well. In short: one library, one
machine, one table and a local directory. The effect of an operation appears once in that table under
[conditions](lakehouse.md#guarantees-and-who-gives-them), and not from end to end. A rollback, an expiry or a cleaning
can end that, if whoever does it [does not know about it](lakehouse.md#the-memory-of-a-table). Nothing in a table says
whether its values [still mean the same](incidents/F18-schema-partition-evolution.md#compared-with-f05).

More in each incident's document, and in [concurrency](concurrency.md#limitations),
[orchestration](orchestration.md#limitations) and [the Explorer](explorer.md#limitations).
