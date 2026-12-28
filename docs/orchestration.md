# Orchestration with Dagster

**Question:** do the guarantees of the core survive when a real orchestrator restarts the pipeline?

They did in every case tested, but not by themselves. Integrating Dagster exposed two problems that
the command line never had. Both are described under [What broke](#what-broke).

## Role

Dagster is optional (`uv sync --locked --extra dagster`), and only
`src/failure_lab/orchestration.py` imports it. It adds no processing. It calls `create_run` and
`advance`, as the command line does, and takes over one responsibility: **restarting**.

| | Command line | Dagster |
|---|---|---|
| Who runs an attempt | A child process of the lab | The step's own process |
| What an injected `SIGKILL` hits | The child | The step |
| Who starts the next attempt | The lab, as the scenario says | Dagster's retry policy, its daemon, or a person |

There is no retry loop of the lab's own in between. If Dagster does not retry, nothing does.

## Start it

```bash
uv sync --locked --extra dagster
DAGSTER_HOME=$PWD/dagster_home uv run --extra dagster dagster dev
```

Then open <http://127.0.0.1:3000>. Dagster's telemetry is switched off in
`dagster_home/dagster.yaml`; the rest of that directory is ignored by Git. Runs are saved in
`artifacts/`, or in `FAILURE_LAB_ARTIFACTS_DIR`.

To launch an experiment, choose the job `experiment` and give it a configuration:

```yaml
ops:
  ground_truth:
    config:
      scenario: partial-write
      strategy: resilient
      options: {fail_point: after-silver, fail_times: 4}
```

A tag `dagster/max_retries: "1"` also lets the daemon launch the run again once.

On a new `DAGSTER_HOME`, run one command first and wait for it: simultaneous first commands race to
create Dagster's own database, and some fail.

## What is an asset

![Assets and their checks after a baseline experiment](images/dagster-assets.jpg)

*A baseline experiment, killed after Bronze, captured before the check `events_do_not_conflict` was added. The experiment is a success and the data is wrong, and
the two are shown separately.*

| Asset | Is | Materialized when |
|---|---|---|
| `ground_truth` | `expected_state.json`, the configuration and the calendar | A new experiment is created |
| `consumer_tables` | What consumers read | A publication exists that no earlier Dagster run left there |
| `experiment_result` | `result.json` | The scenario is over |
| `evaluation_matrix` | The table of all incidents | Every hypothesis held |

Bronze and Silver are not assets. They are internal to the pipeline, and showing them as finished
data would suggest that they can be relied on.

| Check | Severity | Needs the oracle? |
|---|---|---|
| `matches_ground_truth` | Warning | Yes: only a laboratory can run it |
| `announced_batches_arrived` | Warning | No: it uses the producer's calendar |
| `events_do_not_conflict` | Warning | No: it uses the events that arrived |
| `hypothesis_held` | Error | Yes |

A control that ends up wrong is a **successful** Dagster run with a failed `matches_ground_truth`.

Mechanisms left out: partitions (an experiment is not a slice of a dataset), the dbt integration (it
would run the models outside the core), and schedules (see [below](#deliveries-that-do-not-come)).

## Retries

| Mechanism | Started by | Lab run | Dagster run | Limit |
|---|---|---|---|---|
| Step retry | Retry policy | Same | Same | 2 |
| Run retry | Daemon | Same | New, same root | `dagster/max_retries`, 0 by default |
| Re-execution *from failure* | A person | Same | New, same root | – |
| `failure-lab resume` | A person, without Dagster | Same | None | – |
| Launching the job again, or re-executing all of it | A person | **New** | New | – |

Only the last row is a new experiment. The others continue the old one from its committed state.

Not every error deserves another try:

| Error | Step retry | Run retry |
|---|---|---|
| Process killed, I/O error, run in use by someone else | Yes | Yes |
| Invalid configuration, state rejected by the dbt tests | No | No |
| Refused delivery | Not an error: the pipeline finishes and withholds its publication | |

### Evidence

Seed 42, killed at `after-silver` four times in a row, step limit 2, `dagster/max_retries: 1`:

![The first Dagster run: two retries, then failure, then a re-execution](images/dagster-retries-exhausted.jpg)

![The second Dagster run, launched by the daemon, recovers](images/dagster-recovered-run.jpg)

```
$ failure-lab inspect a84a3e
attempts:
  1  after interruption           killed        7.3s  by Dagster run 029b7803, retry 0
  2  after interruption 2         killed        4.8s  by Dagster run 029b7803, retry 1
  3  after interruption 3         killed        5.7s  by Dagster run 029b7803, retry 2
  4  after interruption 4         killed        4.1s  by Dagster run 6ce2fc19, retry 0
  5  after recovery               completed     6.3s  by Dagster run 6ce2fc19, retry 1
  6  after second recovery        completed     0.2s  by Dagster run 6ce2fc19, retry 1
```

Through all four deaths, consumers saw generation 2: correct, one delivery behind. The final state is
the ground truth, in five publications without gaps or repetitions.

The same retries did **not** help the baseline. Killed after Bronze, it was retried, reported
success, and lost 10 events, as it does without Dagster. A retry repeats a step; whether that is a
recovery depends on the step.

| Required case | Test in `tests/test_orchestration.py` |
|---|---|
| After Bronze, between Silver and Gold, after publication | `test_a_native_retry_continues_after_the_step_was_killed` |
| Successive failures, recovery by a new Dagster run | `test_retries_are_limited_and_a_new_dagster_run_continues_the_same_experiment` |
| Invalid input | `test_an_invalid_request_is_not_retried_and_leaves_nothing_behind` |
| Permanent and transient errors | `test_only_errors_that_could_go_away_are_retried` |

## Identities

| Identity | Given by | Survives a step retry | Survives a run retry |
|---|---|---|---|
| `experiment_id` | Configuration and inputs | Yes | Yes |
| Lab `run_id` | `create_run`; tag `failure_lab/run_id` in Dagster | Yes | Yes |
| Dagster root run id | Dagster | Yes | Yes |
| Dagster run id | Dagster | Yes | No |
| Dagster retry number | Dagster | No | Starts again at 0 |
| Lab `attempt` | The lab, 1, 2, 3… | No | No, and never starts again |
| `delivery_seq`, `batch_id`, `generation` | Lab, producer, publication | Yes | Yes |

One Dagster retry can cover several lab attempts: after a recovery, the scenario goes on to its next
stage in the same step. Every line of the journal carries the lab's and Dagster's identifiers.

## Deliveries that do not come

`failure-lab start` creates a run that stands still until its simulated clock is moved. The sensor
`watch_deliveries` looks at every such run about every five seconds and asks what has arrived and what
is overdue. A sensor fits better than a schedule: a schedule follows the real clock, and an absence is
only visible to someone who looks without being triggered.

```bash
uv run failure-lab start missing-delivery
uv run failure-lab clock <run_id> --hours 3.6
```

The sensor has to be switched on in the user interface. Its run key names the *situation*, such as
`…:2-received:batch-003-late`. Observed while moving one clock four times:

| Clock | Situation | Dagster |
|---|---|---|
| 02:00 | 2 received | launched, later evaluations skipped |
| 03:36 | batch 3 late | launched, later evaluations skipped |
| 06:12 | 4 received, batch 3 missing | launched, later evaluations skipped |
| 11:12 | batch 3 arrived | launched, later evaluations skipped |

Run keys save work; they are not what makes this safe. If Dagster launches the same situation again,
the core finds nothing left to do. A run key is used up even if its run fails, so a failure relies on
the retries above.

## What broke

**Two simultaneous runs worked on the same experiment.** The first version passed the lab's run id
from one asset to the next. Dagster stores one value per *asset*, not per run, so three jobs started
together all read the value written last. The run lock kept them from writing at the same time, and
made the mistake visible. Steps now find their experiment through a tag on their own Dagster run.

**A permanent error was repeated by the daemon.** `allow_retries=False` stops the step's retries only.
A run launched with `dagster/max_retries: 2` and an invalid configuration was executed three times. A
permanent failure now also sets that tag to 0, after which the daemon launched nothing.

## Limitations

- Local only: `dagster dev`, SQLite, one machine. No deployment was tried.
- With Dagster's in-process executor, an injected `SIGKILL` would kill Dagster's own process. The
  definitions use the multiprocess executor; do not override it.
- After a `SIGKILL`, detection time includes the retry delay and the start of a new process.
- The sensor's clock is simulated, and it reads `artifacts/` directly.
- `dagster dev` keeps every event in `dagster_home/`, which grows without limit.
