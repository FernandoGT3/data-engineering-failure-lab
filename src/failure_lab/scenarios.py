"""The scenarios the lab can run, and what each strategy is hypothesised to do."""

from collections.abc import Sequence
from dataclasses import dataclass

from failure_lab.domain import Batch, Delivery
from failure_lab.faults import deliver_in_order, replay_batch

STRATEGIES = ("baseline", "resilient")


@dataclass(frozen=True)
class Scenario:
    name: str
    incident: str | None
    description: str
    # Hypothesis under test: does the strategy end in the correct state?
    expected_integrity: dict[str, str]


SCENARIOS = {
    s.name: s
    for s in (
        Scenario(
            name="healthy",
            incident=None,
            description="Every batch is delivered exactly once.",
            expected_integrity={"baseline": "conformant", "resilient": "conformant"},
        ),
        Scenario(
            name="duplicate-batch",
            incident="F01",
            description="A batch that was already processed is delivered again.",
            expected_integrity={"baseline": "violated", "resilient": "conformant"},
        ),
    )
}


def default_replay_batch(batch_count: int) -> int:
    return (batch_count + 1) // 2


def plan_deliveries(
    scenario: Scenario, batches: Sequence[Batch], replay_position: int | None
) -> list[Delivery]:
    deliveries = deliver_in_order(batches)
    if scenario.name == "duplicate-batch":
        position = (
            default_replay_batch(len(batches)) if replay_position is None else replay_position
        )
        return replay_batch(deliveries, position)
    return deliveries
