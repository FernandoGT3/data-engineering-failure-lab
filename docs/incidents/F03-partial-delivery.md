# F03: Partial batch delivery

**Mechanisms studied:** delivery contracts, completeness, containment

## Context

An upload is cut short, or a producer job crashes halfway. The file that arrives is often perfectly
valid, just with fewer rows. Nothing in the file says that something is missing.

## Hypotheses

1. A pipeline that trusts what it finds publishes incomplete results without any error.
2. For such a pipeline, sending the batch again does not repair the data.
3. A manifest written by the producer turns a silent loss into an explicit refusal, and makes it
   possible to tell *wrong* from *unknown*.

## Contract

The producer writes `manifest.json` next to the data, before anything can go wrong in transit. The
fault is applied afterwards, so the manifest never describes the damaged file.

```json
{
  "manifest_version": 1,
  "schema_version": 1,
  "batch_id": "batch-002",
  "delivery_id": "0002-batch-002",
  "record_count": 3,
  "files": [{"name": "batch-002.parquet", "sha256": "…", "record_count": 3}]
}
```

| Verdict | Meaning |
|---|---|
| `accepted` | The manifest is valid and the files match it |
| `rejected` | The manifest is valid, and proves that a file is missing, short or altered |
| `unverifiable` | There is no usable manifest. The data may be perfect or not; nothing proves either |

## Injection

| `--damage` | In transit | Verdict |
|---|---|---|
| `partial` (default) | Only the first half of the events is in the file | `rejected` |
| `missing-file` | Only the manifest arrives | `rejected` |
| `altered` | Right number of events, one wrong amount | `rejected` |
| `missing-manifest` | Only the data arrives, intact | `unverifiable` |
| `invalid-manifest` | The manifest is cut in half; the data is intact | `unverifiable` |

The damaged batch is the middle one (`--damage-batch`). After all other batches, the producer sends
it again, intact.

## Strategies

**Baseline.** Loads whatever is there. A missing file counts as an empty batch.

**Resilient.** Verifies every delivery before Bronze. A refused one stays in the landing zone as
evidence, with its verdict and reasons in `control.deliveries`. Later batches are still loaded and
transformed, but **no publication happens while a batch is outstanding**. When a valid resend has
been transformed, everything is published at once, through the same mechanism as in
[F04](F04-partial-write.md).

## A batch that never arrives

A manifest says what is in a delivery. It cannot say that there is no delivery. For that, the producer
announces a calendar in advance, `expected_deliveries.json`, written before any fault is planned.

Each batch is expected at a time, tolerated for 30 minutes, and considered missing after 3 hours. The
clock is simulated.

| State | Meaning |
|---|---|
| `not_due`, `due` | Not expected yet, or within tolerance |
| `late`, `missing` | Not arrived after the tolerance, or after the deadline. **Raises an alert** |
| `received` | Arrived and accepted; `on_time` says whether within tolerance |
| `refused` | Something arrived, and broke the contract |
| `recovered` | Accepted after a refusal, or after the deadline |
| `unannounced` | Arrived, but is not in the calendar |
| `unknown` | Neither announced nor received. Nothing is claimed about it, least of all that it is missing |

A missing batch **does not block publications**, unlike a refused one. A refused batch proves that
data exists and is wrong, and its producer can resend it. Waiting for one that may never come would
hold back everything else for good. Consumers get a consistent but incomplete state, and an alert.

| Seed 42, batch 3 missing | Baseline | Resilient |
|---|---|---|
| Raises an alert | never | `late`, then `missing` |
| Arrives after the deadline | correct | correct, `recovered` |
| Never arrives (`--arrival never`) | 10 events short, reports success | 10 events short, reports `missing` |

When the batch never arrives, no strategy ends up right. The difference is who knows.

Late (`F02`) and missing are different things: a late event is in a batch that did arrive.

## Reproduce

```bash
uv run failure-lab compare partial-delivery
uv run failure-lab compare partial-delivery --damage altered
uv run failure-lab compare partial-delivery --damage missing-manifest
uv run failure-lab compare missing-delivery
uv run failure-lab compare missing-delivery --arrival never
```

## Results

Seed 42, 20 orders, 5 batches. Paid revenue in the ground truth: 3,212.60.

| Damage | Baseline before the resend | Baseline after the resend | Resilient before the resend | Resilient after the resend |
|---|---|---|---|---|
| `partial` | **5 events missing**, 2,791.00 | **duplicates**, 3,703.77 | 3 behind, 1,250.62 | correct |
| `missing-file` | **10 events missing**, 2,299.83 | correct | 3 behind, 1,250.62 | correct |
| `altered` | **one wrong event**, 3,212.60 | **duplicates**, 4,125.37 | 3 behind, 1,250.62 | correct |
| `missing-manifest` | correct, 3,212.60 | **duplicates**, 4,125.37 | 3 behind, 1,250.62 | correct |
| `invalid-manifest` | correct, 3,212.60 | **duplicates**, 4,125.37 | 3 behind, 1,250.62 | correct |

## Learnings

- **The correct resend made the baseline worse.** The full batch was added to the part that was
  already there. Only `missing-file` recovered, because there was nothing to add to.
- **A row count is not enough.** `altered` has the declared number of records. Only the hash
  catches it. Before the resend, total revenue was even right, because the wrong amount belonged to
  an event that does not count towards it.
- **Caution has a price.** With `missing-manifest` the data was intact. Until the resend, the
  baseline was right *and* current, while resilient showed a state three deliveries old. The lab
  chooses stale over possibly wrong; another business could reasonably choose differently.
- **Unblocking needs care.** An earlier design released the publication as soon as the resend was
  *accepted*. A crash before it was *transformed* would then have published a state with a hole.
  There is a test for this combination of F03 and F04.

## Limitations

- The manifest is trusted. A producer that omits events *and* declares the smaller number goes
  unnoticed. A gap in an order's sequence may reveal it, but not if the last event is missing.
- One outstanding batch blocks every consumer, including those who do not need it.
- A damaged copy of a batch that had already been processed also blocks until it is resent, because
  it might have contained something new.
- The calendar is trusted like the manifest. A batch that the producer forgot to announce cannot be
  missed.
- Only the resilient strategy checks the calendar, and only when an attempt runs. Something has to run
  it even if nothing arrives; under Dagster, that is a [sensor](../orchestration.md).
- What happens when the schema itself changes is a different incident, [F05](F05-schema-drift.md).
