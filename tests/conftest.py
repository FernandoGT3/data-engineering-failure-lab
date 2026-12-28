from collections.abc import Callable, Sequence
from pathlib import Path

import pytest

from failure_lab.domain import Batch, OrderEvent
from failure_lab.faults import deliver_in_order
from failure_lab.fixtures import load_fixture_batches
from failure_lab.pipeline import consumer_schema, run_pipeline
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
