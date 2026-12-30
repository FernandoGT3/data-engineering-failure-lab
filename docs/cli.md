# Command line

Every command is run as `uv run failure-lab <command>`, and explains itself with `--help`.

```bash
uv run failure-lab list
uv run failure-lab run healthy
uv run failure-lab run duplicate-batch --strategy baseline
uv run failure-lab compare late-events
uv run failure-lab compare partial-delivery --damage altered
uv run failure-lab compare partial-write --fail-point after-silver
uv run failure-lab evaluate
```

```bash
uv run failure-lab history
uv run failure-lab inspect <run_id>
uv run failure-lab resume <run_id>
```

`run` executes one strategy, `compare` every strategy relevant to the scenario, and `evaluate` every
variant of every incident ([how to read the result](evaluation.md)). The commands `history`,
`inspect`, `metrics`, `trace` and `prune` work on [past runs](observability.md), and `report` and `demo`
build [the Explorer](explorer.md) from them. `check-export`
looks for private data in a generated site, `check-demo` asks whether it is complete enough to be [the public
one](releasing.md#3-publish-the-demo), and `fetch-demo` downloads a published one and compares each file with its list of
hashes. `resume` continues
a run that was interrupted. `start` and `clock` create and drive a run that
[waits for a supervisor](orchestration.md#deliveries-that-do-not-come).

| Option | Applies to | Meaning |
|---|---|---|
| `--source generated` (default) | all | Synthetic data from `--seed` (42), `--orders` (20) and `--batches` (5) |
| `--source fixture` | all | The eight hand-written events in `fixtures/orders_small/` |
| `--artifacts-dir PATH` | all | Where runs are saved (default: `artifacts/`) |
| `--replay-batch N` | `duplicate-batch` | Which batch is delivered twice |
| `--late-batch N` | `late-events` | Which batch arrives last |
| `--damage KIND`, `--damage-batch N` | `partial-delivery` | What goes wrong in transit, and to which batch |
| `--fail-point POINT`, `--fail-delivery N`, `--fail-mode MODE`, `--fail-times N` | `partial-write` | Where, when, how and how often the pipeline stops |
| `--missing-batch N`, `--arrival WHEN` | `missing-delivery` | Which batch does not come, and whether it ever does |
| `--drift KIND`, `--drift-batch N` | `schema-drift` | What the producer changes, and from which batch |
| `--update-key KEY`, `--regression-from N` | `wrong-update-key` | Which key replaces `order_id`, and from which delivery |
| `--jobs N` | `evaluate`, `demo` | Experiments at a time (default: 4) |

`N` defaults to the middle batch.

| Exit code | `run` | `compare`, `evaluate` |
|---|---|---|
| 0 | State is correct | Every strategy behaved as hypothesised |
| 1 | Pipeline failed to execute | A pipeline failed, and no hypothesis said so |
| 2 | Invalid usage | Invalid usage |
| 3 | Pipeline executed, state is wrong | A hypothesis was refuted |

Every run gets its own directory, `artifacts/runs/<run_id>/`, which is never reused:

- `result.json`: configuration, seed, input hashes, versions, attempts, observations, statuses,
  metrics, divergence counts and the first 50 divergences in full
- `journal.jsonl`: every step of every attempt, written as it happened
- `expected_state.json` and `observed_state.json`: the two states that were compared
- `lab.duckdb`: the database, with every layer, open to any query
- `landing/`: the files and manifests as delivered
- `dbt/`: compiled SQL and logs
- `expected_deliveries.json`: the calendar the producer announced
- `config.json`, `progress.json`: what is needed to continue the run in another process
- `run.lock`, `attempt-N.log`: coordination and output of the separate processes

`run` and `resume` return 1 if another process is using the run, `check-export` if it finds something
private, `check-demo` if something is missing or changed, and `fetch-demo` if a file is not what its list says.

`run_id` identifies an execution. `experiment_id` identifies its configuration and inputs, so
repetitions of the same experiment share it.

## Streaming

`failure-lab streaming` has commands of its own. They need the `streaming` extra, and are described in
[the streaming lab](streaming.md#run-it). `up`, `status`, `down`, `compare` and `evaluate` also need Docker.
[`prune`](streaming.md#resources-and-retention) and [`detection`](streaming.md#reconciliation) do not.

Streaming runs are not part of `history`, which only knows batch. `report` includes them, from `artifacts/streaming` or `--streaming-dir`, and
needs neither the extra nor Docker for that. `demo --streaming-dir artifacts/streaming` adds the documented matrix to
the demo, and refuses if it is not complete.

## Lakehouse

`failure-lab lakehouse` needs the `lakehouse` extra, and is described in [the lakehouse lab](lakehouse.md#run-it). `up`,
`status` and `down` need Docker. `compare`, `evaluate`, `storm`, `trial` and `races` need it too, unless they are told
to use `--catalog sqlite`. `snapshots` and `verify` never do. `trial contention` needs PostgreSQL in any case.

`verify <directory>` reads the tables of earlier runs [a second time](lakehouse.md#a-second-reader-of-the-metadata),
without PyIceberg, and compares. It changes nothing. It counts those that agree, differ, and cannot be compared, and
ends with 0 only if all of them agree.

Lakehouse runs are not part of `history`. `report` shows those in `artifacts/lakehouse`, or in `--lakehouse-dir`, and
needs neither the extra nor Docker for that. `demo --lakehouse-dir artifacts/lakehouse` adds the documented ones to the
demo, and refuses if one of them is missing.
