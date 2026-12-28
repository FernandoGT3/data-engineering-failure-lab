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

Each document has the same parts: context, hypotheses, injection, strategies, how to reproduce it, results,
learnings and limitations. The results of all of them side by side are in [evaluation](../evaluation.md).
