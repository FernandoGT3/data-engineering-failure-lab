# History, logs, metrics and traces

For a visual view of the same evidence, see the [Explorer](explorer.md).

Everything on this page is derived from what a run leaves in its directory. There is no index and no
collector. Nothing here takes part in recovery, and nothing is sent anywhere.

## History

```bash
uv run failure-lab history --incident F03
uv run failure-lab inspect <run_id>
```

Any unique part of a run id is enough. `--json` gives the same content to other programs.

| Question | Where |
|---|---|
| Which incidents and strategies ran? | `history` |
| Did the pipeline finish? | status |
| Was the final state right? | final state |
| Were consumers shown inconsistent data? | exposed |
| How many attempts, and how long did recovery take? | tries, recovery |
| Which deliveries are absent or refused? | notes; `inspect` has the reasons |
| Which events contradict each other? | notes; `inspect` lists them |
| What was published last? | `inspect` |

| Status | Meaning |
|---|---|
| `succeeded`, `failed` | As recorded |
| `running` | Somebody holds the run's lock |
| `interrupted` | An attempt was started and never finished, and nobody holds the lock |
| `waiting` | Created, or driven by a clock, and not finished |
| `unreadable` | Its files cannot be parsed |

An index such as SQLite was considered and rejected. Listing 108 runs took 0.2 seconds, and a second
copy of the facts could disagree with the first.

## Logs

`journal.jsonl` is the structured log: one JSON object per step, flushed to disk before anything else
happens. Every line has the lab's run id, the attempt and, under Dagster, the Dagster run, root run
and retry number.

## Metrics

```bash
uv run failure-lab metrics
```

This prints the Prometheus text format, so that a dashboard can be added later without changing the
pipeline: runs, attempts, recoveries, publications, refused deliveries, absent batches, open conflicts, divergences,
staleness and time per step, by scenario and strategy. They are gauges computed from the runs that
exist now, not counters of everything that ever happened.

## Traces

```bash
uv run failure-lab trace <run_id> > trace.json
```

This prints one OpenTelemetry trace in the OTLP JSON encoding: a span for the experiment, one per
attempt, and one per step (receive, verify, ingest, transform, publish, withhold,
check-conflicts, check-expectations).

**Traces are built afterwards from the journal, not emitted by an SDK.** An attempt that dies from
`SIGKILL` can neither close its spans nor flush its exporter, and those attempts are the point of this
lab. The journal survives them. Two more things follow:

- Identifiers are computed from the run id, so attempts from different processes, and from different
  Dagster runs, belong to the same trace without passing any context around.
- The pipeline needs no telemetry library. A test parses the output with OpenTelemetry's own protocol
  definitions.

The price is that traces are not live, and that a span ends at the attempt's last sign of life, not at
the exact moment of its death.

## Disk space

Runs are never deleted automatically. Almost all of their size can be produced again:

| Part | Kept by `prune` | Why |
|---|---|---|
| `config.json`, `result.json`, `progress.json`, `journal.jsonl`, calendar | Yes | The evidence. Small, and not reproducible |
| `lab.duckdb`, expected and observed state, landing zone, dbt files | No | Large. The configuration produces them again, with the same `experiment_id` |

```bash
uv run failure-lab prune --keep 20
```

This only lists what would go. `--apply` removes it. Runs that failed, wait, were interrupted or are
in use are never touched. A pruned run stays in the history, but cannot be resumed.
