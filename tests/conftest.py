from collections.abc import Callable, Sequence
from pathlib import Path

import pytest

from failure_lab import runner
from failure_lab.domain import Batch, OrderEvent
from failure_lab.experiment import ExperimentConfig
from failure_lab.faults import deliver_in_order
from failure_lab.fixtures import load_fixture_batches
from failure_lab.pipeline import consumer_schema, run_pipeline
from failure_lab.retention import prune
from failure_lab.runner import advance, create_run, run_experiment
from failure_lab.validation import State, read_state


@pytest.fixture
def fixture_batches() -> list[Batch]:
    return load_fixture_batches()


@pytest.fixture
def events(fixture_batches) -> dict[str, OrderEvent]:
    return {e.event_id: e for batch in fixture_batches for e in batch.events}


@pytest.fixture
def materialize(tmp_path: Path) -> Callable[[str, Sequence[Batch]], State]:
    """Deliver batches in the given order through the real pipeline and read the final state."""
    count = 0

    def run(strategy: str, batches: Sequence[Batch]) -> State:
        nonlocal count
        count += 1
        run_dir = tmp_path / f"pipeline-{count}"
        run_dir.mkdir()
        run_pipeline(run_dir, strategy, deliver_in_order(batches), [])
        return read_state(run_dir / "lab.duckdb", consumer_schema(strategy))

    return run


@pytest.fixture(scope="session")
def varied_history(tmp_path_factory) -> tuple[Path, dict[str, str]]:
    """Real runs in every state that a history can contain. Tests only read them."""
    artifacts_dir = tmp_path_factory.mktemp("varied")

    def config(scenario, strategy, **options):
        return ExperimentConfig(scenario, strategy, source="fixture", **options)

    configs = {
        "exposed": config("partial-write", "baseline"),
        "contained": config("partial-write", "resilient"),
        "silent": config("late-events", "arrival-order"),
        "refused": config("partial-delivery", "resilient"),
        "pruned": config("duplicate-batch", "baseline"),
        "right": config("healthy", "baseline"),
        "disputed": config("schema-drift", "resilient", drift="changed-meaning"),
        "damaged": config("healthy", "baseline"),
    }
    ids = {name: run_experiment(c, artifacts_dir)["run_id"] for name, c in configs.items()}
    prune(artifacts_dir / "runs" / ids["pruned"])
    (artifacts_dir / "runs" / ids["damaged"] / "result.json").write_text('{"config": {')

    ids["waiting"] = create_run(config("missing-delivery", "resilient"), artifacts_dir, True).name

    interrupted = create_run(config("healthy", "resilient"), artifacts_dir)
    ids["interrupted"] = interrupted.name

    def work_then_vanish(*args, **kwargs):
        runner_perform(*args, **kwargs)
        raise SystemExit  # leaves the attempt open, as a crash would

    runner_perform = runner.perform
    with pytest.MonkeyPatch.context() as patch, pytest.raises(SystemExit):
        patch.setattr(runner, "perform", work_then_vanish)
        advance(interrupted)
    return artifacts_dir, ids
