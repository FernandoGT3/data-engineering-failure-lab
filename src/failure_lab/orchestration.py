"""Dagster definitions. The only module that knows about Dagster, which is an optional extra.

It supervises the same ``create_run`` and ``advance`` that the command line uses. The difference is
who restarts the pipeline: here an injected fault hits the step's own process, and the only thing
that brings the experiment back is Dagster's retry policy, or a re-execution of the Dagster run.

Steps find their experiment through a tag of their own Dagster run. They must not receive it as an
asset value: Dagster stores one value per asset, not per run, so of two simultaneous runs one would
pick up the experiment of the other.
"""

import json
import os
from pathlib import Path
from typing import Any

import dagster as dg

from failure_lab.conflicts import describe_conflicts
from failure_lab.evaluation import evaluate, judge
from failure_lab.experiment import ExperimentConfig, experiment_id, prepare
from failure_lab.live import read_clock, situation
from failure_lab.paths import DEFAULT_ARTIFACTS_DIR
from failure_lab.pipeline import DATA_ERRORS
from failure_lab.runner import advance, create_run, load_experiment

MAX_STEP_RETRIES = 2
RUN_ID_TAG = "failure_lab/run_id"

# The same input would fail in the same way, so trying again is pointless.
PERMANENT_ERRORS = (ValueError, *DATA_ERRORS)


class Artifacts(dg.ConfigurableResource):
    """Where runs are kept. Shared with the command line, so either can inspect or resume them."""

    directory: str

    @property
    def path(self) -> Path:
        return Path(self.directory)

    def run_dir(self, run_id: str) -> Path:
        if Path(run_id).name != run_id or not (self.path / "runs" / run_id).is_dir():
            raise dg.Failure(f"no such run: {run_id}", allow_retries=False)
        return self.path / "runs" / run_id


class ExperimentRequest(dg.Config):
    scenario: str = "partial-write"
    strategy: str = "resilient"
    source: str = "generated"
    # Any other field of ExperimentConfig, such as {"fail_point": "after-silver"}.
    options: dict[str, Any] = {}  # noqa: RUF012 (a pydantic field, copied per instance)


class EvaluationRequest(dg.Config):
    source: str = "generated"
    jobs: int = 3


class LiveRun(dg.Config):
    run_id: str


@dg.asset(group_name="experiment")
def ground_truth(
    context: dg.AssetExecutionContext, config: ExperimentRequest, artifacts: Artifacts
) -> dg.MaterializeResult:
    """A new experiment: its configuration, calendar and expected final state, before any fault.

    Re-executing a Dagster run *from failure* skips this step, and so continues the same experiment.
    Launching the job again, or re-executing all of it, creates another one.
    """
    try:
        request = ExperimentConfig(
            config.scenario, config.strategy, source=config.source, **config.options
        )
        run_dir = create_run(request, artifacts.path)
    except (TypeError, ValueError) as error:
        raise _permanent(context, f"invalid experiment: {error}") from error
    context.instance.add_run_tags(context.run.run_id, {RUN_ID_TAG: run_dir.name})
    return dg.MaterializeResult(
        metadata={
            "run_id": run_dir.name,
            "experiment_id": experiment_id(prepare(request)),
            "expected_state": dg.MetadataValue.path(run_dir / "expected_state.json"),
        },
    )


@dg.multi_asset(
    name="pipeline",
    group_name="experiment",
    deps=[ground_truth],
    outs={
        # Not required: if nothing valid was published, there is nothing to materialize.
        "consumer_tables": dg.AssetOut(
            is_required=False, description="What consumers read, once it has been published."
        ),
        "experiment_result": dg.AssetOut(description="The lab's verdict, saved as result.json."),
    },
    internal_asset_deps={
        "consumer_tables": {dg.AssetKey("ground_truth")},
        "experiment_result": {dg.AssetKey("ground_truth")},
    },
    retry_policy=dg.RetryPolicy(max_retries=MAX_STEP_RETRIES, delay=1),
)
def pipeline(context: dg.AssetExecutionContext, artifacts: Artifacts):
    """Run the pipeline until the scenario is over. A retry continues from the committed state."""
    run_dir = artifacts.run_dir(_lab_run_id(context))
    yield from _materializations(context, _advance(context, run_dir), run_dir)


@dg.asset_check(asset="consumer_tables")
def matches_ground_truth(
    context: dg.AssetCheckExecutionContext, artifacts: Artifacts
) -> dg.AssetCheckResult:
    """Is the data right? Only the lab can tell: a real pipeline has no ground truth.

    A warning, not an error: a control that ends up wrong is what some experiments are about.
    """
    record = _record(context, artifacts)
    return dg.AssetCheckResult(
        passed=record["integrity_status"] == "conformant",
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"divergences": record["divergence_counts"]},
    )


@dg.asset_check(asset="consumer_tables")
def announced_batches_arrived(
    context: dg.AssetCheckExecutionContext, artifacts: Artifacts
) -> dg.AssetCheckResult:
    """Is the data complete? Known from the producer's calendar, so a real pipeline can tell."""
    record = _record(context, artifacts)
    batches = record["expectations"].get("batches", {})
    absent = {b: s["state"] for b, s in batches.items() if s["state"] in ("late", "missing")}
    return dg.AssetCheckResult(
        passed=not absent,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"absent": absent, "calendar_checked": bool(batches)},
    )


@dg.asset_check(asset="consumer_tables")
def events_do_not_conflict(
    context: dg.AssetCheckExecutionContext, artifacts: Artifacts
) -> dg.AssetCheckResult:
    """Do received events contradict each other? Known from the events alone, without the truth.

    A warning: the tables are published without the disputed events, and a person has to decide.
    """
    conflicts = _record(context, artifacts)["conflicts"]
    counts = (
        {k: conflicts[k] for k in ("events", "versions", "orders", "kinds")} if conflicts else {}
    )
    return dg.AssetCheckResult(
        passed=not counts.get("events"),
        severity=dg.AssetCheckSeverity.WARN,
        metadata={**counts, "quarantine_checked": conflicts is not None},
    )


@dg.asset_check(asset="experiment_result")
def hypothesis_held(
    context: dg.AssetCheckExecutionContext, artifacts: Artifacts
) -> dg.AssetCheckResult:
    """Did it end as predicted? This is the success of the experiment, not of the data."""
    record = _record(context, artifacts)
    return dg.AssetCheckResult(
        passed=judge(record, {})["hypothesis_held"],
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={k: record[k] for k in ("integrity_status", "containment", "recovery")},
    )


@dg.asset(group_name="evaluation")
def evaluation_matrix(
    config: EvaluationRequest, artifacts: Artifacts
) -> dg.MaterializeResult[None]:
    """Every incident with every relevant strategy."""
    directory, rows = evaluate({"source": config.source}, artifacts.path, config.jobs)
    refuted = [row["run_id"] for row in rows if not row["hypothesis_held"]]
    if refuted:
        raise dg.Failure(f"refuted, or failed to run: {refuted}", allow_retries=False)
    return dg.MaterializeResult(
        metadata={
            "experiments": len(rows),
            "table": dg.MetadataValue.md((directory / "evaluation.md").read_text()),
            "saved_to": dg.MetadataValue.path(directory),
        }
    )


@dg.op(retry_policy=dg.RetryPolicy(max_retries=MAX_STEP_RETRIES, delay=1))
def advance_live_run(context: dg.OpExecutionContext, config: LiveRun, artifacts: Artifacts) -> None:
    """Bring a live run up to its clock. Harmless if there is nothing to do."""
    run_dir = artifacts.run_dir(config.run_id)
    record = _advance(context, run_dir)
    for output in _materializations(context, record, run_dir):
        context.log_event(
            dg.AssetMaterialization(asset_key=output.output_name, metadata=output.metadata)
        )


@dg.job(description="Launched by the watch_deliveries sensor.")
def react_to_deliveries():
    advance_live_run()


@dg.sensor(
    job=react_to_deliveries,
    minimum_interval_seconds=5,
    default_status=dg.DefaultSensorStatus.STOPPED,
)
def watch_deliveries(context: dg.SensorEvaluationContext, artifacts: Artifacts):
    """Notice what has arrived, and what should have. An absence triggers nothing by itself.

    The run key names the situation, so evaluating the same one again launches nothing.
    """
    requests = []
    for clock_file in sorted(artifacts.path.glob("runs/*/clock.json")):
        run_dir = clock_file.parent
        if _is_over(run_dir):
            continue
        key = situation(run_dir, load_experiment(run_dir)[1], read_clock(run_dir))
        requests.append(
            dg.RunRequest(
                run_key=key,
                run_config={"ops": {"advance_live_run": {"config": {"run_id": run_dir.name}}}},
                tags={RUN_ID_TAG: run_dir.name},
            )
        )
    return requests or dg.SkipReason("no live run is waiting for anything")


experiment = dg.define_asset_job(
    "experiment",
    selection=dg.AssetSelection.groups("experiment"),
    description="One new experiment, from its ground truth to its verdict.",
)
evaluation = dg.define_asset_job("evaluation", selection=dg.AssetSelection.groups("evaluation"))

defs = dg.Definitions(
    assets=[ground_truth, pipeline, evaluation_matrix],
    asset_checks=[
        matches_ground_truth,
        announced_batches_arrived,
        events_do_not_conflict,
        hypothesis_held,
    ],
    jobs=[experiment, evaluation, react_to_deliveries],
    sensors=[watch_deliveries],
    resources={
        "artifacts": Artifacts(
            directory=os.environ.get("FAILURE_LAB_ARTIFACTS_DIR", str(DEFAULT_ARTIFACTS_DIR))
        )
    },
    # One process per step attempt. An injected SIGKILL must hit a step, and nothing else.
    executor=dg.multiprocess_executor.configured({"max_concurrent": 2}),
)


def experiment_job() -> dg.JobDefinition:
    """The job, in the form that ``dg.reconstructable`` needs to launch it from Python."""
    return defs.resolve_job_def("experiment")


def _lab_run_id(context) -> str:
    """The experiment of this Dagster run or, if it is a re-execution, of the one it continues."""
    run = context.instance.get_run_by_id(context.run.run_id)
    while run is not None:
        if RUN_ID_TAG in run.tags:
            return run.tags[RUN_ID_TAG]
        run = run.parent_run_id and context.instance.get_run_by_id(run.parent_run_id)
    raise dg.Failure("this run has no experiment: launch the whole job", allow_retries=False)


def _record(context, artifacts: Artifacts) -> dict:
    return json.loads((artifacts.run_dir(_lab_run_id(context)) / "result.json").read_text())


def _permanent(context, reason: str) -> dg.Failure:
    """A failure that is not worth repeating, by the step or by the daemon.

    ``allow_retries`` only concerns the step. Whether the daemon launches the run again depends on
    this tag, which may have been set when the run was launched.
    """
    context.instance.add_run_tags(context.run.run_id, {"dagster/max_retries": "0"})
    return dg.Failure(reason, allow_retries=False)


def _advance(context, run_dir: Path) -> dict:
    run = context.run
    correlation = {
        "dagster_run_id": run.run_id,
        "dagster_root_run_id": _root(context),
        "dagster_retry": context.retry_number,
    }
    # A re-execution does not inherit the tag, and people look for it in the user interface.
    context.instance.add_run_tags(run.run_id, {RUN_ID_TAG: run_dir.name})
    context.log.info(f"continuing {run_dir.name}")
    try:
        record = advance(run_dir, isolate=False, context=correlation)
    except PERMANENT_ERRORS as error:
        raise _permanent(context, f"{type(error).__name__}: {error}") from error
    for attempt in record["attempts"]:
        context.log.info(f"attempt {attempt['attempt']}: {attempt['label']}, {attempt['outcome']}")
    if (conflicts := record["conflicts"]) and conflicts["events"]:
        context.log.warning(describe_conflicts(conflicts))
    return record


def _materializations(context, record: dict, run_dir: Path):
    """Report tables only for a state that consumers can see and that was not reported before."""
    if (published := _new_publication(record, _root(context))) is not None:
        last = record["observations"][-1]
        yield dg.Output(
            None,
            output_name="consumer_tables",
            metadata={
                "run_id": record["run_id"],
                "revenue_cents": last["visible"]["revenue_cents"],
                "state_sha256": last["state_sha256"],
                **published,
            },
        )
    yield dg.Output(
        None,
        output_name="experiment_result",
        metadata={
            "run_id": record["run_id"],
            "integrity": record["integrity_status"],
            "hypothesis": record["expected_integrity_status"],
            "containment": record["containment"],
            "attempts": len(record["attempts"]),
            "result": dg.MetadataValue.path(run_dir / "result.json"),
        },
    )


def _new_publication(record: dict, dagster_root: str) -> dict | None:
    """The latest publication, unless an earlier Dagster run already left it there.

    The controls have no publication step: whatever dbt wrote is what consumers read.
    """
    observations = record["observations"]
    if not observations:
        return None
    if record["strategy"] != "resilient":
        return {}
    contexts = {a["attempt"]: a["context"] for a in record["attempts"]}
    earlier = [
        o["layers"]["publication"]
        for o in observations
        if contexts[o["attempt"]].get("dagster_root_run_id") != dagster_root
    ]
    latest = observations[-1]["layers"]["publication"]
    return None if earlier and earlier[-1] == latest else latest


def _root(context) -> str:
    """Shared by a Dagster run and all of its re-executions."""
    return context.run.root_run_id or context.run.run_id


def _is_over(run_dir: Path) -> bool:
    try:
        record = json.loads((run_dir / "result.json").read_text())
    except FileNotFoundError:
        return False
    return record["integrity_status"] != "not_evaluated"
