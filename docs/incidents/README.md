# Incident catalogue

| Incident | Scenario | In one sentence | What contained it here |
|---|---|---|---|
| [F01](F01-duplicate-batch.md) Duplicate batch | `duplicate-batch` | A resent batch is counted twice | Comparing the content of events |
| [F02](F02-late-events.md) Late events | `late-events` | Old events overwrite newer ones | The source's sequence decides |
| [F03](F03-partial-delivery.md) Partial delivery | `partial-delivery` | An incomplete file is taken for a complete one | A manifest with hashes |
| [F03](F03-partial-delivery.md#a-batch-that-never-arrives) Missing delivery | `missing-delivery` | A batch never arrives, and nobody notices | A calendar. It alerts, and cannot repair |
| [F04](F04-partial-write.md) Partial write | `partial-write` | A restart after a crash loses data and reports success | One transaction for state and checkpoint |
| [F05](F05-schema-drift.md) Schema drift | `schema-drift` | A field changes, and becomes a wrong number | A versioned schema. An undeclared change of meaning was not contained |
| [F06](F06-wrong-update-key.md) Wrong update key | `wrong-update-key` | Correct rows are merged into the wrong place | A reconciliation before publishing |

In the optional [streaming lab](../streaming.md):

| Incident | Scenario | In one sentence | What contained it here |
|---|---|---|---|
| [F07](F07-offset-commit.md) Consumer crash | `consumer-crash` | The lag is zero, and records are lost or counted twice | The position in the transaction of the sink |
| [F08](F08-cdc-replay.md) CDC replay | `cdc-replay` | A repeated change at a new offset looks like news | An identity from the source |
| [F09](F09-source-transactions.md) Source transactions | `source-transactions` | Readers see states that the source never had | Whole transactions, in the order of their commits |
| [F10](F10-deletes.md) Deletes and tombstones | `deletes` | An old tombstone deletes a living row | Ignoring tombstones, and remembering deleted rows |
| [F11](F11-snapshot.md) Snapshot | `snapshot` | A second snapshot does not say what is gone | A complete snapshot replaces the state |

Each document has the same parts: context, hypotheses, injection, strategies, how to reproduce it, results,
learnings and limitations. The results of the batch incidents side by side are in [evaluation](../evaluation.md).
Those of the streaming lab are in the output of `failure-lab streaming evaluate`.
