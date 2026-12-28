import json

import pytest

from failure_lab import runner
from failure_lab.runner import ExperimentConfig, run_experiment
from failure_lab.transform import TransformError

F01_BASELINE = ExperimentConfig("duplicate-batch", "baseline", source="fixture")
F01_RESILIENT = ExperimentConfig("duplicate-batch", "resilient", source="fixture")


def _files(run_dir):
    return {p: p.read_bytes() for p in run_dir.rglob("*") if p.is_file()}


def test_repeating_an_experiment_reproduces_it_without_touching_the_first_run(tmp_path):
    config = ExperimentConfig("duplicate-batch", "baseline", seed=11, orders=12, batches=3)
    first = run_experiment(config, tmp_path)
    first_dir = tmp_path / "runs" / first["run_id"]
    snapshot = _files(first_dir)
    second = run_experiment(config, tmp_path)
    second_dir = tmp_path / "runs" / second["run_id"]

    assert first["run_id"] != second["run_id"]
    assert _files(first_dir) == snapshot
    for field in ("experiment_id", "deliveries", "expected", "observed", "divergences"):
        assert first[field] == second[field]
    for name in ("expected_state.json", "observed_state.json"):
        assert (first_dir / name).read_bytes() == (second_dir / name).read_bytes()


def test_a_corrupted_run_does_not_leak_into_the_next_one(tmp_path):
    assert run_experiment(F01_BASELINE, tmp_path)["integrity_status"] == "violated"
    assert run_experiment(F01_RESILIENT, tmp_path)["integrity_status"] == "conformant"


def test_successful_execution_with_wrong_state_is_an_integrity_violation(tmp_path):
    record = run_experiment(F01_BASELINE, tmp_path)
    saved = json.loads((tmp_path / "runs" / record["run_id"] / "result.json").read_text())

    assert saved["execution_status"] == "succeeded"
    assert saved["integrity_status"] == "violated"
    assert saved["config"]["replay_batch"] == 2  # defaults are recorded, not implied
    assert [(d["batch_id"], d["injected_fault"]) for d in saved["deliveries"]] == [
        ("batch-001", None),
        ("batch-002", None),
        ("batch-003", None),
        ("batch-002", "F01"),
    ]
    assert saved["deliveries"][1]["file_sha256"] == saved["deliveries"][3]["file_sha256"]
    assert saved["expected"]["revenue_cents"] == 14500
    assert saved["observed"]["revenue_cents"] == 24500
    assert saved["divergence_counts"] == {
        "daily_revenue.wrong_content": 1,
        "order_events.wrong_multiplicity": 3,
        "orders.wrong_multiplicity": 1,
    }
    assert saved["duration_seconds"] > 0


def test_operational_failure_is_recorded_and_integrity_is_not_judged(tmp_path, monkeypatch):
    def failing_dbt(database, strategy, delivery_seq, work_dir):
        if delivery_seq == 2:
            raise TransformError("simulated")

    monkeypatch.setattr(runner, "run_dbt", failing_dbt)
    record = run_experiment(F01_RESILIENT, tmp_path)
    saved = json.loads((tmp_path / "runs" / record["run_id"] / "result.json").read_text())

    assert saved["execution_status"] == "failed"
    assert saved["integrity_status"] == "not_evaluated"
    assert saved["error"] == "TransformError: simulated"
    assert [d["delivery_seq"] for d in saved["deliveries"]] == [1]


def test_experiment_id_distinguishes_configurations():
    def identify(**changes):
        config = ExperimentConfig(
            **{"scenario": "duplicate-batch", "strategy": "baseline"} | changes
        )
        batches, resolved = runner._resolve_input(config)
        deliveries = runner.plan_deliveries(
            runner.SCENARIOS[config.scenario], batches, resolved["replay_batch"]
        )
        return runner._experiment_id(resolved, deliveries)

    assert identify() == identify()
    variants = [{}, {"seed": 1}, {"strategy": "resilient"}, {"replay_batch": 1}]
    assert len({identify(**v) for v in variants}) == len(variants)


def test_invalid_configurations_are_rejected():
    with pytest.raises(ValueError, match="replay_batch"):
        ExperimentConfig("healthy", "resilient", replay_batch=1)
    with pytest.raises(ValueError, match="strategy"):
        ExperimentConfig("healthy", "magic")
