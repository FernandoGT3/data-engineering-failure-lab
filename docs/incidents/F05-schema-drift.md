# F05: Schema drift

**Mechanisms studied:** schema contracts, compatible and incompatible evolution, changes of meaning

## Context

A producer adds a field, renames one, or starts sending amounts in another unit. In
[F03](F03-partial-delivery.md) the file differs from what the producer meant to send, and a hash proves
it. Here the hash is right: this is exactly the file that the producer meant to send. The two sides just
no longer agree on what it means.

## Hypotheses

Written in `scenarios.py` before the first run:

1. A missing column stops a pipeline loudly. A changed type or meaning does not. It becomes a wrong
   number.
2. A versioned schema can tell a compatible change from an incompatible one *before* loading it.
3. A change of meaning that nobody declares gets past every strategy, the resilient one included.

## Contract

`schemas.py` lists the versions that the pipeline knows. The manifest names the version of a delivery.

| Version | Fields |
|---|---|
| 1 | The seven fields of an event, all required |
| 2 | The same, plus an optional `channel` |

The manifest is checked first, then the hash, then the schema: names, types, undeclared fields and nulls
in required fields.

| Verdict | When |
|---|---|
| `accepted` | The file has the schema that its manifest declares |
| `rejected` | The file contradicts the declared version |
| `unverifiable` | The version is unknown. The file may be fine, but nothing here can tell |

## Injection

The change starts at the middle batch (`--drift-batch`).

| `--drift` | What the producer does | Declared version |
|---|---|---|
| `optional-field` | Adds `channel`, from this batch on | 2 |
| `undeclared-field` | Adds `channel` | 1 |
| `removed-field` | Drops `amount_cents` | 1 |
| `renamed-field` | Renames `amount_cents` to `amount` | 1 |
| `changed-type` (default) | Sends `amount_cents` as a decimal in currency units: 123.45, not 12345 | 1 |
| `unsupported-version` | Includes 15.00 for shipping in every amount | 3 |
| `changed-meaning` | The same, and says nothing | 1 |

`optional-field` is permanent. In the other cases one batch is affected, and the producer sends a correct
copy of it at the end.

## Strategies

**Baseline.** Loads the fields it knows by name, and lets the database convert the types.

**Resilient.** Refuses the delivery before Bronze, and withholds publication until a valid copy arrives,
as in F03. Fields of a newer supported version are accepted, and left out until a model needs them.

## Reproduce

```bash
uv run failure-lab compare schema-drift
uv run failure-lab compare schema-drift --drift optional-field
uv run failure-lab compare schema-drift --drift renamed-field
uv run failure-lab compare schema-drift --drift changed-meaning
```

## Results

Seed 42, 20 orders, 5 batches. Paid revenue in the ground truth: 3,212.60. All hypotheses held.

| Drift | Baseline before the resend | Baseline after | Resilient before the resend | Resilient after |
|---|---|---|---|---|
| `optional-field` | – | correct | – | correct |
| `undeclared-field` | correct | **duplicates**, 4,125.37 | 3 behind | correct |
| `removed-field`, `renamed-field` | stopped, 1 behind | stopped, 1 behind | 3 behind | correct |
| `changed-type` | **2,308.97** | **duplicates**, 3,221.74 | 3 behind | correct |
| `unsupported-version` | **3,257.60** | **duplicates**, 4,170.37 | 3 behind | correct |
| `changed-meaning` | **3,257.60** | **duplicates**, 4,170.37 | **3,257.60** | **2,299.83**, 10 events quarantined |

## Learnings

- **The loud failure was the harmless one.** Without the column, the baseline stopped, and its consumers
  kept a correct state, one delivery old. With the wrong type it went on, and 123.45 currency units were
  rounded to 123 cents.
- **A wrong total can look right.** After the resend, `changed-type` left revenue 0.3% above the truth:
  one batch almost worthless, and then counted again.
- **No dbt test noticed any of this in time.** `unique` failed only after the resend, because of the
  duplicates. Amounts that are positive integers pass every test that knows nothing about prices.
- **`changed-meaning` got past every check of the resilient strategy.** Names, types, hash and version all
  agree. When the corrected copy came, the same event ids had other contents. That is a conflict without
  a winner, so both versions of 10 events went into quarantine, and 9 orders fell back to an older state. The
  strategy ended up wrong in another way. In this experiment it left evidence behind, but raised no alert.
  [One was added afterwards](#the-alert-that-was-missing).
- **Of the mechanisms implemented here, only the version number stopped a change of meaning,** and only
  because the producer raised it: `unsupported-version` is the same change, announced. That says nothing about
  mechanisms that were not tried. Semantic contracts, checks on the distribution of values, reconciliation with
  an external source, or a business rule such as a price list could also notice it.
- **Strictness has a price.** `undeclared-field` was harmless, and still held publications back.

## The alert that was missing

The results above are those of the original experiment, and have not been changed. They showed a gap: the
pipeline knew that 10 events contradicted each other, and told nobody. After every attempt, the resilient
strategy now reports what is in its quarantine:

```
10 events in identity conflict: 20 versions, 9 orders affected
```

| | |
|---|---|
| Source | Only the events that the pipeline received. The ground truth is not involved |
| Identity conflict | The same `event_id` arrived with different content |
| Version conflict | Several events claim the same `sequence` of one order |
| Counted | Events in dispute, versions of them, and orders affected, separately |
| Where | Journal, `result.json`, `history`, `inspect`, metrics, traces, the Explorer, and a warning in Dagster |
| Effect | None on the data. Nothing is withheld, and no version is chosen |

Repeating the experiment gave the same tables, the same divergences and the same verdict. Only the detection is
different:

| `changed-meaning`, resilient | Original experiment | With the alert |
|---|---|---|
| Consumers saw | wrong data | wrong data |
| Final state | violated, revenue 2,299.83 | violated, revenue 2,299.83 |
| Alert | none | after the resend: 10 events, 20 versions, 9 orders |
| Counted as | wrong, and no alert | wrong, and an alert that came too late |

**The alert makes the conflict visible. It does not detect the change of meaning.** Before the corrected copy
arrives, there is one version of each event and nothing to compare it with, while consumers already read wrong
amounts. If the producer never corrects them, the alert never comes.

## Limitations

- An undeclared change of meaning is not detected when it arrives. Checks on the distribution of amounts might
  have helped; none was tried.
- Conflicts are reported, not resolved.
- Supporting a new version takes a change in the code. There is no schema registry and no negotiation.
- Only Parquet files with flat records were studied.
- `channel` is accepted, and not carried into Silver.
