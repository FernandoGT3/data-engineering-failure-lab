# Recovery guide

What to do when a run of the resilient strategy does not publish. The general answer is to run it again.
Every step first checks what it already committed.

```bash
uv run failure-lab history
uv run failure-lab inspect <run_id>
uv run failure-lab resume <run_id>
```

| What you see | What it means | What helps |
|---|---|---|
| Status `interrupted` | The process died, and nobody continued | `resume` |
| Status `running` for a long time | A process, possibly an orphaned child, holds the lock | Wait for it, or end that process. Do not delete the lock file |
| `delivery N rejected` | The file contradicts its manifest | A correct copy from the producer. Retrying does not help |
| `delivery N unverifiable` | No usable manifest, or an unknown schema version | A manifest, or support for the version in `schemas.py` |
| `withheld … (rejected)` | Publication waits for that batch | The same as above |
| `state rejected by <test>` | The new state failed its tests, and was not published | Correct the model. The next attempt rebuilds `orders` from the history |
| A batch is `late` or `missing` | It was announced, and did not arrive | Ask the producer. The other batches are published meanwhile |
| `N events in … conflict` | Received events contradict each other, and wait in quarantine | Ask the producer which version is right. `inspect` lists the events, orders and deliveries. The lab has no workflow for applying the answer |

## What consumers have in the meantime

The last published generation: complete, consistent, and possibly old. `inspect` says how old.

## What retrying cannot repair

- A batch that is refused, and never sent again
- A landed file that was lost before Bronze was committed
- A model that keeps failing its tests
- A corrupted database file
- Data that is wrong in a way that nothing implemented here detects, such as an undeclared
  [change of meaning](incidents/F05-schema-drift.md#learnings)

## With an orchestrator

Permanent errors are not retried: an invalid configuration, an incompatible schema, a rejected state. See
[orchestration](orchestration.md) for which mechanism repeats what, and how often.
