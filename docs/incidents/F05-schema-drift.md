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
- **`changed-meaning` defeats the lab's own resilient strategy.** Names, types, hash and version all
  agree. When the corrected copy came, the same event ids had other contents. That is a conflict without
  a winner, so both versions of 10 events went into quarantine, and 9 orders fell back to an older state. The strategy ended up
  wrong in another way. It did leave evidence behind, but raised no alert.
- **The version number is the only defence against a change of meaning.** `unsupported-version` is the
  same change, announced. It is refused.
- **Strictness has a price.** `undeclared-field` was harmless, and still held publications back.

## Limitations

- An undeclared change of meaning is not detected. Checks on the distribution of amounts might have
  helped; none was tried.
- Supporting a new version takes a change in the code. There is no schema registry and no negotiation.
- Only Parquet files with flat records were studied.
- `channel` is accepted, and not carried into Silver.
