"""The guarantees of the core, when Dagster is what restarts the pipeline.

Everything that involves a retry runs through Dagster's real multiprocess executor, and is checked
against the events that Dagster itself recorded.
"""

import json
import subprocess
import sys
from collections import Counter
from datetime import timedelta

import pytest

dg = pytest.importorskip("dagster")

from failure_lab import runner  # noqa: E402
from failure_lab.expectations import FIRST_DAY  # noqa: E402
from failure_lab.experiment import ExperimentConfig  # noqa: E402
from failure_lab.journal import read_journal  # noqa: E402
from failure_lab.live import move_clock  # noqa: E402
from failure_lab.orchestration import (  # noqa: E402
    MAX_STEP_RETRIES,
    RUN_ID_TAG,
    Artifacts,
    defs,
    experiment_job,
    watch_deliveries,
)
from failure_lab.runner import create_run  # noqa: E402
from failure_lab.transform import StateRejected  # noqa: E402


@pytest.fixture
def instance(tmp_path):
    home = tmp_path / "dagster"
    home.mkdir()
    overrides = {"telemetry": {"enabled": False}}
    with dg.DagsterInstance.local_temp(str(home), overrides=overrides) as instance:
        yield instance


def _config(tmp_path, scenario="partial-write", strategy="resilient", **options):
    request = {"scenario": scenario, "strategy": strategy, "source": "fixture", "options": options}
    return {
        "resources": {"artifacts": {"config": {"directory": str(tmp_path / "artifacts")}}},
        "ops": {"ground_truth": {"config": request}},
    }


def _launch(instance, config, **options):
    job = dg.reconstructable(experiment_job)
    with dg.execute_job(job, instance, run_config=config, raise_on_error=False, **options) as done:
        return done.run_id, done.success


def _again_from_failure(instance, config, run_id):
    options = dg.ReexecutionOptions.from_failure(run_id, instance)
    return _launch(instance, config, reexecution_options=options)


def _events(instance, run_id):
    entries = instance.all_logs(run_id)
    return [e.dagster_event for e in entries if e.dagster_event]


def _step_events(instance, run_id, step="pipeline"):
    return Counter(e.event_type_value for e in _events(instance, run_id) if e.step_key == step)


def _materialized(instance, run_id, asset="consumer_tables"):
    return [
        {k: v.value for k, v in e.materialization.metadata.items()}
        for e in _events(instance, run_id)
        if e.event_type_value == "ASSET_MATERIALIZATION" and e.asset_key.path == [asset]
    ]


def _checks(instance, run_id):
    evaluations = [
        e.asset_check_evaluation_data
        for e in _events(instance, run_id)
        if e.event_type_value == "ASSET_CHECK_EVALUATION"
    ]
    return {e.check_name: (e.passed, e.severity.value) for e in evaluations}


def _lab_run(instance, tmp_path, run_id):
    run_dir = tmp_path / "artifacts" / "runs" / instance.get_run_by_id(run_id).tags[RUN_ID_TAG]
    return json.loads((run_dir / "result.json").read_text()), read_journal(
        run_dir / "journal.jsonl"
    )


@pytest.mark.parametrize(
    "options",
    [
        {"fail_point": "after-bronze"},
        {"fail_point": "after-silver"},
        # The last thing the dead process did was to commit generation 3.
        {"fail_point": "after-publish", "fail_delivery": 3},
    ],
    ids=lambda o: o["fail_point"],
)
def test_a_native_retry_continues_after_the_step_was_killed(tmp_path, instance, options):
    run_id, success = _launch(instance, _config(tmp_path, **options))
    record, journal = _lab_run(instance, tmp_path, run_id)
    events = _step_events(instance, run_id)

    assert success
    assert (events["STEP_UP_FOR_RETRY"], events["STEP_RESTARTED"]) == (1, 1)
    assert [a["outcome"] for a in record["attempts"]] == ["killed", "completed", "completed"]
    assert [a["context"]["dagster_retry"] for a in record["attempts"]] == [0, 1, 1]
    assert {a["context"]["dagster_run_id"] for a in record["attempts"]} == {run_id}

    assert record["integrity_status"] == "conformant"
    assert record["containment"] == "contained"
    assert record["observations"][-1]["layers"]["publication"]["generation"] == 3
    loaded = [e["delivery_seq"] for e in journal if e["step"] == "bronze-loaded"]
    assert sorted(loaded) == sorted(set(loaded))

    (tables,) = _materialized(instance, run_id)
    assert tables["generation"] == 3
    assert tables["revenue_cents"] == record["expected"]["revenue_cents"]


def test_a_rejected_state_is_not_retried_and_a_re_execution_recovers_after_the_fix(
    tmp_path, instance
):
    """F06: the gate stops the run. Trying again with the same faulty deployment is pointless."""
    config = _config(tmp_path, scenario="wrong-update-key", update_key="last-event")
    first, success = _launch(instance, config)
    record, _ = _lab_run(instance, tmp_path, first)
    assert not success
    assert _step_events(instance, first)["STEP_UP_FOR_RETRY"] == 0
    assert _materialized(instance, first) == []
    assert [a["outcome"] for a in record["attempts"]] == ["failed"]

    second, success = _again_from_failure(instance, config, first)  # the next stage has the fix
    record, _ = _lab_run(instance, tmp_path, second)
    assert success
    assert _checks(instance, second)["hypothesis_held"] == (True, "ERROR")
    assert (record["integrity_status"], record["containment"]) == ("conformant", "contained")


def test_retries_are_limited_and_a_new_dagster_run_continues_the_same_experiment(
    tmp_path, instance
):
    config = _config(tmp_path, fail_point="before-publish", fail_times=MAX_STEP_RETRIES + 1)
    first, success = _launch(instance, config)
    record, _ = _lab_run(instance, tmp_path, first)
    assert not success
    assert _step_events(instance, first)["STEP_UP_FOR_RETRY"] == MAX_STEP_RETRIES
    assert _step_events(instance, first)["STEP_FAILURE"] == 1
    assert _materialized(instance, first) == []  # generation 1 is visible, but not what was asked
    assert record["execution_status"] == "in_progress"

    # Dagster keeps one stored value per asset. Another experiment in between must not matter.
    other, _ = _launch(instance, _config(tmp_path, scenario="healthy"))
    second, success = _again_from_failure(instance, config, first)

    assert success
    experiments = [instance.get_run_by_id(r).tags[RUN_ID_TAG] for r in (first, second, other)]
    assert experiments[0] == experiments[1] != experiments[2]
    record, _ = _lab_run(instance, tmp_path, second)
    assert record["integrity_status"] == "conformant"
    assert record["containment"] == "contained"
    outcomes = [a["outcome"] for a in record["attempts"]]
    assert outcomes == ["killed"] * (MAX_STEP_RETRIES + 1) + ["completed"] * 2
    assert {a["context"]["dagster_root_run_id"] for a in record["attempts"]} == {first}
    assert len(list((tmp_path / "artifacts" / "runs").iterdir())) == 2


def test_a_control_that_ends_up_wrong_is_a_successful_experiment(tmp_path, instance):
    config = _config(tmp_path, strategy="baseline", fail_point="after-bronze")
    run_id, success = _launch(instance, config)
    record, _ = _lab_run(instance, tmp_path, run_id)
    assert success
    assert record["integrity_status"] == "violated"
    assert _checks(instance, run_id) == {
        "matches_ground_truth": (False, "WARN"),
        "announced_batches_arrived": (True, "WARN"),
        "events_do_not_conflict": (True, "WARN"),
        "hypothesis_held": (True, "ERROR"),
    }


def test_conflicting_events_are_a_warning_in_dagster_too(tmp_path, instance):
    config = _config(tmp_path, scenario="schema-drift", drift="changed-meaning")
    result = _in_process(instance, config)
    assert result.success  # the pipeline did its job, and says that somebody has to look
    [check] = [
        e for e in result.get_asset_check_evaluations() if e.check_name == "events_do_not_conflict"
    ]
    assert (check.passed, check.severity.value) == (False, "WARN")
    counts = {k: v.value for k, v in check.metadata.items() if k in ("events", "versions")}
    assert counts["versions"] == 2 * counts["events"] > 0


def _in_process(instance, config):
    return experiment_job().execute_in_process(
        run_config=config, instance=instance, raise_on_error=False
    )


def test_an_invalid_request_is_not_retried_and_leaves_nothing_behind(tmp_path, instance):
    result = _in_process(instance, _config(tmp_path, fail_delivery=99))
    assert not result.success
    events = _step_events(instance, result.run_id, "ground_truth")
    assert (events["STEP_FAILURE"], events["STEP_UP_FOR_RETRY"]) == (1, 0)
    # What the daemon looks at before it launches a failed run again.
    assert instance.get_run_by_id(result.run_id).tags["dagster/max_retries"] == "0"
    assert not (tmp_path / "artifacts").exists()


@pytest.mark.parametrize(
    ("error", "retries"),
    [(StateRejected("unique_orders: 1"), 0), (OSError("disk"), MAX_STEP_RETRIES)],
    ids=["permanent", "transient"],
)
def test_only_errors_that_could_go_away_are_retried(
    tmp_path, instance, monkeypatch, error, retries
):
    def fail(*_):
        raise error

    monkeypatch.setattr(runner, "perform", fail)
    result = _in_process(instance, _config(tmp_path, scenario="healthy"))
    record, _ = _lab_run(instance, tmp_path, result.run_id)
    assert not result.success
    assert _step_events(instance, result.run_id)["STEP_UP_FOR_RETRY"] == retries
    assert [a["outcome"] for a in record["attempts"]] == ["failed"] * (retries + 1)
    assert record["execution_status"] == "failed"
    assert _materialized(instance, result.run_id) == []


def _live_run(tmp_path, **options):
    config = ExperimentConfig("missing-delivery", "resilient", source="fixture", **options)
    return create_run(config, tmp_path / "artifacts", live=True)


def _evaluate_sensor(tmp_path, instance):
    artifacts = Artifacts(directory=str(tmp_path / "artifacts"))
    with dg.build_sensor_context(instance=instance) as context:
        result = watch_deliveries(context, artifacts=artifacts)
    return [] if isinstance(result, dg.SkipReason) else result


def _react(tmp_path, instance, request):
    config = request.run_config | {
        "resources": {"artifacts": {"config": {"directory": str(tmp_path / "artifacts")}}}
    }
    job = defs.resolve_job_def("react_to_deliveries")
    result = job.execute_in_process(run_config=config, instance=instance, tags=request.tags)
    assert result.success
    return _materialized(instance, result.run_id)


def test_the_sensor_asks_once_per_situation_and_reacts_to_an_absence(tmp_path, instance):
    run_dir, keys, published = _live_run(tmp_path), [], []
    for hours in (1, 1.2, 2.6, 5.1, 7):
        move_clock(run_dir, FIRST_DAY + timedelta(hours=hours))
        (request,) = _evaluate_sensor(tmp_path, instance)
        assert _evaluate_sensor(tmp_path, instance)[0].run_key == request.run_key
        keys.append(request.run_key.split(":", 1)[1])
        # Even if Dagster did launch it again, the core has nothing left to do.
        published.append([t["generation"] for t in _react(tmp_path, instance, request)])
        assert _react(tmp_path, instance, request) == []
    assert keys == [
        "1-received",
        "1-received",
        "1-received:batch-002-late",
        "2-received:batch-002-missing",
        "3-received",
    ]
    assert published == [[1], [], [], [2], [3]]
    assert _evaluate_sensor(tmp_path, instance) == []  # the run is over
    record = json.loads((run_dir / "result.json").read_text())
    assert record["integrity_status"] == "conformant"
    assert record["detection"]["pipeline"][:2] == ["delivery late", "delivery missing"]


def test_the_core_does_not_need_dagster(tmp_path):
    code = """
import sys
sys.modules["dagster"] = None  # importing it now fails
from failure_lab.cli import main
sys.exit(main(["run", "healthy", "--source", "fixture", "--artifacts-dir", sys.argv[1]]))
"""
    done = subprocess.run([sys.executable, "-c", code, str(tmp_path)], capture_output=True)
    assert done.returncode == 0, done.stderr
