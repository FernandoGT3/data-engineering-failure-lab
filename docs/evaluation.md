# Evaluating the four incidents

```bash
uv run failure-lab evaluate
```

This runs every variant of every incident with every relevant strategy, 31 experiments, and saves the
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

## Results

Seed 42, 20 orders, 5 batches. In the 15 resilient experiments, the final state was correct and
consumers never saw an inconsistent one. They are left out of this table. All 31 results matched the
hypotheses in `scenarios.py`.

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
| F04 | `after-bronze` | baseline | inconsistent | violated | – | `contains_every_bronze_event` |
| F04 | `after-silver` | baseline | inconsistent | conformant | – | `matches_orders` |
| F04 | `after-silver`, last delivery | baseline | inconsistent | violated | – | `matches_orders` |
| F04 | `before-publish`, `after-publish` | baseline | consistent | conformant | – | – |

## What dbt tests can and cannot see

All tests in this section were executed, 15 per control and observation. The controls do not run them
as part of their pipelines: the lab runs them on a copy of the database to see what they *would* have
said. The resilient pipeline does run its tests, as a gate before each publication.

| Kind | Tests | Failed for |
|---|---|---|
| Conventional (shipped with dbt) | `unique`, `not_null`, `accepted_values`, `relationships` | Duplicates, and nothing else |
| Domain (written for this project) | `contains_every_bronze_event`, `matches_orders`, `holds_latest_sequence`, `has_contiguous_sequences` | Lost deliveries, layers that disagree, overwritten states, gaps |

- **`unique` earns its place.** It catches F01 in full, even when revenue is unaffected.
- **`not_null`, `accepted_values` and `relationships` never failed.** These incidents produce rows
  that are valid one by one. The set is what is wrong.
- **For F02 and F04, conventional tests reported nothing** while the data was wrong.
- **For F03, `unique` fails too late, and for another reason:** it sees the duplicates created by the
  resend, not the damaged delivery.
- **No test sees `altered` before the resend.** A plausible but wrong amount can only be detected by
  comparing with something outside the pipeline, here the hash declared by the producer.
- `matches_orders` does not fail for F01: Gold faithfully summarizes duplicated orders. Agreement
  between layers does not mean that they are right.

This is evidence about these incidents and this small set of tests. dbt can express many others,
including checks against external data, that were not tried.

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
