# Evaluating the incidents

```bash
uv run failure-lab evaluate
```

This runs every variant of every incident with every relevant strategy, 60 experiments, and saves the
table to `artifacts/evaluations/<id>/`.

## Criteria

One word such as "success" hides too much. Each run is judged by separate criteria:

| Criterion | Question | Field in `result.json` |
|---|---|---|
| Operational success | Did the pipeline finish? | `execution_status`, `attempts[].outcome` |
| Integrity | Is the final state exactly the ground truth? | `integrity_status`, `divergences` |
| Consistency | Is the visible state one that was correct at *some* point? | `observations[].consistent` |
| Freshness | If so, how many deliveries ago? | `observations[].deliveries_behind` |
| Completeness | Which events were received but are not visible? Which have not arrived? | `observations[].events_missing`, `events_not_received` |
| Containment | Were consumers ever shown an inconsistent state? | `containment` |
| Detection | Who would have noticed, and when? | `detection` |
| Recovery | After the recovery stage, is the state right? | `recovery` |

Consistency and freshness are judged with the oracle: the visible state is compared with the ground
truth after each prefix of the deliveries received so far.

"Recovery succeeded" says that the final state is right, not that nothing went wrong on the way. The
baseline can recover *and* have exposed an inconsistent state.

## Four questions, not one

A run can answer each of these differently, so no two of them are ever added up or used for one another:

| Question | Answer | In the 60 experiments of the matrix |
|---|---|---|
| Was the experiment executed? | The pipeline finished, or stopped with an error | 58 and 2 |
| Did it end as predicted? | The hypothesis is confirmed or refuted | 60 and 0 |
| Is the final state right? | Conformant or violated | 38 and 22 |
| Did consumers see wrong data on the way? | Contained or exposed | 40 and 20 |

**60 confirmed hypotheses are not 60 correct pipelines.** In 22 of them, the prediction was that the final state
would be wrong, and it was. If the evidence is missing or unreadable, a run is *not evaluated*. That is a fifth
answer, and never counts as a success.

### Which runs are counted

| Set | Runs | With a result | What it is |
|---|---:|---:|---|
| Main matrix | 60 | 60 | `evaluate`: every variant once, on the same data. 28 baseline, 4 arrival-order, 28 resilient |
| Additional cases of the demo | 4 | 3 | One comparison with seed 255, and one run that still waits for a batch |
| A local history | any | any | Whatever you ran. It repeats experiments, so its percentages mean nothing |

The Explorer counts the matrix and the additional cases separately. Up to phase 4 it did not: its demo said
"18 of 63", while the documents said "17 of 60". Both were right. The 18th is the arrival-order run with seed 255,
whose damage repaired itself after consumers had seen it, and whose hypothesis was refuted.

### Wrong, and nobody was told

A run counts as *wrong without an alert* if consumers were shown wrong data or ended up with it, while the pipeline
succeeded and none of its own checks raised an alert. What the lab's tests or its oracle found does not count.

| | Phase 4 | Now |
|---|---:|---:|
| Matrix: wrong, and no alert | 17 of 60 | 16 of 60 |
| Matrix: wrong, and an alert only after the correction | not counted | 1 of 60 |
| Demo with its additional cases: wrong, and no alert | 18 of 63 | 17 of 63 |

The data did not get better. The one run that moved is `changed-meaning` with the resilient strategy, which now
[reports the events in its quarantine](incidents/F05-schema-drift.md#the-alert-that-was-missing). All 64 runs of
the demo were repeated with and without the alert: identifiers, states, revenue, divergences and every other
detection are the same. Records of earlier runs are not changed, and are shown as "not recorded".

## Results

Seed 42, 20 orders, 5 batches. All 60 results matched the hypotheses in `scenarios.py`, which include
cases where the resilient strategy is expected to end up wrong. Its 28 experiments are left out of this
table. Two of them did end up wrong: a batch that never arrives, and an undeclared change of meaning. Only
in the second one did consumers see an inconsistent state.

[The Explorer](explorer.md) shows all of them, with the raw data behind each cell.

| Incident | Case | Control | Consumers saw | Final state | Conventional dbt tests | Domain dbt tests |
|---|---|---|---|---|---|---|
| F01 | replay of batch 3 | baseline | inconsistent | violated | `unique` | – |
| F01 | replay of batch 1 | baseline | inconsistent | violated | `unique` | – |
| F02 | late batch | baseline | consistent | conformant | – | `has_contiguous_sequences` before the late batch |
| F02 | late batch | arrival-order | inconsistent | violated | – | `has_contiguous_sequences` before, `holds_latest_sequence` after |
| F03 | `partial` | baseline | inconsistent | violated | only after the resend: `unique` | `has_contiguous_sequences` before the resend |
| F03 | `missing-file` | baseline | inconsistent | conformant | – | `has_contiguous_sequences` before the resend |
| F03 | `altered` | baseline | inconsistent | violated | only after the resend: `unique` | – |
| F03 | `missing-manifest`, `invalid-manifest` | baseline | inconsistent | violated | only after the resend: `unique` | – |
| F04 | `before-bronze-commit` | baseline | 1 behind | conformant | – | – |
| F04 | `after-bronze` | baseline | inconsistent | violated | – | `contains_every_bronze_event`, and `has_contiguous_sequences` after the recovery |
| F04 | `after-silver` | baseline | inconsistent | conformant | – | `matches_orders` |
| F04 | `after-silver`, last delivery | baseline | inconsistent | violated | – | `matches_orders` |
| F04 | `before-publish`, `after-publish` | baseline | consistent | conformant | – | – |
| F04 | `after-bronze`, three times in a row | baseline | inconsistent | violated | – | as for once |
| F03 | `missing-delivery`, arrives after its deadline | baseline | consistent | conformant | – | `has_contiguous_sequences` before it arrives |
| F03 | `missing-delivery`, never arrives | baseline | consistent, incomplete | violated | – | `has_contiguous_sequences` |
| F05 | `optional-field` | baseline | consistent | conformant | – | – |
| F05 | `undeclared-field` | baseline | inconsistent | violated | only after the resend: `unique` | – |
| F05 | `removed-field`, `renamed-field` | baseline | consistent, 1 behind | violated | – | – |
| F05 | `changed-type`, `unsupported-version`, `changed-meaning` | baseline | inconsistent | violated | only after the resend: `unique` | – |
| F06 | all three keys | baseline | consistent | conformant | – | – |
| F06 | `last-event` | arrival-order | inconsistent | violated | `unique` | `holds_latest_sequence` |
| F06 | `order-date-merge` | arrival-order | inconsistent | violated | `unique` | `covers_every_order` |
| F06 | `order-date-replace` | arrival-order | inconsistent | violated | – | `covers_every_order` |

With `removed-field` and `renamed-field` the pipeline stopped with an error, as hypothesised. That is a
failure somebody notices.

### Earlier results

The 37 experiments of phase 3 were repeated once more in phase 5, after the alert about conflicts was added.
Identifiers, states, verdicts and file hashes are identical.

The 37 experiments of phase 3 were repeated in phase 4. Their identifiers, states, verdicts, file hashes and
detections are identical. The new test `covers_every_order` runs in them too, and reported nothing.

The 31 experiments of phase 2 were repeated in phase 3. Their identifiers, visible states,
divergences, verdicts and file hashes are identical. Two entries about detection changed:

- F02, resilient: the calendar now also reports the batch as late.
- F04, `after-bronze`, baseline: `has_contiguous_sequences` was missing from this table. In phase 2, dbt
  kept the first copy of the database open, so its tests judged later observations of these runs by
  old data. Every verdict comes from the oracle, not from dbt, and was unaffected.

## What dbt tests can and cannot see

All tests in this section were executed, 16 per control and observation. The controls do not run them
as part of their pipelines: the lab runs them on a copy of the database to see what they *would* have
said. The resilient pipeline does run its tests, as a gate before each publication.

| Kind | Tests | Failed for |
|---|---|---|
| Unit (dbt) | One per incremental model, on a few rows | Nothing: the SQL was never wrong |
| Conventional (shipped with dbt) | `unique`, `not_null`, `accepted_values`, `relationships` | Duplicates, and nothing else |
| Domain (written for this project) | `contains_every_bronze_event`, `covers_every_order`, `matches_orders`, `holds_latest_sequence`, `has_contiguous_sequences` | Lost deliveries, lost orders, layers that disagree, overwritten states, gaps |

- **`unique` earns its place.** It catches F01 in full, even when revenue is unaffected.
- **`not_null`, `accepted_values` and `relationships` never failed.** These incidents produce rows
  that are valid one by one. The set is what is wrong.
- **For F02 and F04, conventional tests reported nothing** while the data was wrong.
- **For F03, `unique` fails too late, and for another reason:** it sees the duplicates created by the
  resend, not the damaged delivery.
- **No test sees `altered` before the resend.** A plausible but wrong amount can only be detected by
  comparing with something outside the pipeline, here the hash declared by the producer.
- **No test sees F05 before the resend either.** A wrong unit is a valid number.
- **For F06, the kind of test decides.** Unit tests see nothing, `unique` sees repetitions, and only
  `covers_every_order` sees orders that are gone ([details](incidents/F06-wrong-update-key.md#results)).
- `matches_orders` does not fail for F01: Gold faithfully summarizes duplicated orders. Agreement
  between layers does not mean that they are right.

This is evidence about these incidents and this small set of tests. dbt can express many others,
including checks against external data, that were not tried.

## What blocks, and what only informs

| Verification | Effect | Available outside a laboratory? |
|---|---|---|
| Manifest, file hashes and schema version | Block: the delivery is refused, publications wait | Yes |
| dbt tests of the resilient models | Block: the state is never published, and the next attempt rebuilds it | Yes |
| Accepted but untransformed delivery | Blocks publications | Yes |
| Gap in an order's sequence | Informs: gaps are normal while events are late | Yes |
| Calendar: late or missing batch | Informs | Yes |
| Events that contradict each other | Informs: the undisputed rest is still published | Yes |
| Comparison with the ground truth | Informs, afterwards | **No** |

A pipeline can know that a batch is missing. It cannot know that its data is right, only that nothing
it is able to check is wrong.

## Metrics

Everything in `metrics` is measured from the database, the journal or a clock, never simulated:
deliveries received and refused, repeated event rows, publications made and withheld, attempts, and
`detection_seconds`, `recovery_seconds` and `total_seconds`.

Two resilient runs, executed one at a time on a laptop:

| Run | Detection | Recovery | Total |
|---|---:|---:|---:|
| `partial-write` | 0.015 s | 3.411 s | 10.495 s |
| `partial-delivery` | 0.021 s | 0.726 s | 8.405 s |

- Detection in F04 is the time until the lab saw the process end. In F03, it is the time from
  arrival to verdict.
- Recovery is the duration of the recovery attempt. In F04 that is a new process, which has to parse
  the dbt project again.
- These are single measurements, and mostly dbt startup time.

`recovery_seconds` resembles an RTO, and `deliveries_behind` an RPO. They are **not** recovery
objectives for a production system: there is no scheduler, no network, no queue and no person to
page, and the recovery starts immediately.
