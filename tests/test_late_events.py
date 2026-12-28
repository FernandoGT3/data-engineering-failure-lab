"""F02: valid events that arrive after newer ones."""

from datetime import date

import pytest

from failure_lab.generator import generate_batches
from failure_lab.oracle import derive_ground_truth
from failure_lab.runner import ExperimentConfig, run_experiment
from failure_lab.validation import compare_states

JAN_1, JAN_2, JAN_3 = date(2025, 1, 1), date(2025, 1, 2), date(2025, 1, 3)


def _run(tmp_path, strategy, **options):
    return run_experiment(
        ExperimentConfig("late-events", strategy, source="fixture", **options), tmp_path
    )


def test_state_before_the_late_batch_uses_what_is_known(materialize, fixture_batches):
    """batch-002 is missing: ord-C is first heard of through its second event."""
    first, _, third = fixture_batches
    state = materialize("resilient", [first, third])
    assert sorted(state["orders"]) == [
        ("ord-A", "placed", 1, "evt-001", JAN_1, 10000, False),
        ("ord-B", "paid", 3, "evt-006", JAN_1, 4500, False),
        ("ord-C", "cancelled", 2, "evt-007", JAN_2, 8000, False),
        ("ord-D", "placed", 1, "evt-008", JAN_3, 2000, False),
    ]


@pytest.mark.parametrize("strategy", ["baseline", "resilient"])
def test_a_late_event_changes_only_what_it_is_the_latest_word_on(tmp_path, strategy):
    record = _run(tmp_path, strategy)
    before, after, rerun = record["observations"]

    # evt-003 is the newest event of ord-A, so a published day is corrected. evt-004 and evt-005
    # are older than what is known about ord-B and ord-C, so 2 January stays as it was.
    assert before["visible"]["revenue_cents"] == 4500
    assert after["visible"]["revenue_cents"] == 14500
    assert after["revised_days"] == [JAN_1]
    assert before["events_not_received"] == 3
    assert before["events_missing"] == 0
    assert all(o["deliveries_behind"] == 0 for o in record["observations"])
    assert rerun["state_sha256"] == after["state_sha256"]
    assert record["integrity_status"] == "conformant"
    assert record["metrics"]["repeated_event_rows_in_bronze"] == 0


def test_arrival_order_lets_old_events_overwrite_new_ones(tmp_path):
    record = _run(tmp_path, "arrival-order")
    before, after, rerun = record["observations"]

    assert before["consistent"]  # nothing is wrong until the late batch arrives
    assert not after["consistent"]
    assert after["events_missing"] == 0  # every event is there; only the state is wrong
    assert after["visible"]["revenue_cents"] == 10000  # ord-B went from paid back to placed
    assert rerun["state_sha256"] == after["state_sha256"]
    assert record["divergence_counts"] == {
        "daily_revenue.wrong_content": 2,
        "orders.wrong_content": 2,
    }
    assert record["integrity_status"] == record["expected_integrity_status"] == "violated"


def test_arrival_order_is_correct_while_batches_arrive_in_order(materialize, fixture_batches):
    """The control differs from the others only in the fault under study."""
    state = materialize("arrival-order", fixture_batches)
    assert compare_states(derive_ground_truth(fixture_batches), state) == []


def test_resilient_converges_when_every_batch_arrives_in_reverse(materialize):
    batches = generate_batches(seed=5, orders=30, batches=4)
    state = materialize("resilient", batches[::-1])
    assert compare_states(derive_ground_truth(batches), state) == []


@pytest.mark.parametrize("late_batch", [0, 3])
def test_a_batch_that_cannot_be_late_is_rejected(tmp_path, late_batch):
    with pytest.raises(ValueError, match="late batch"):
        _run(tmp_path, "resilient", late_batch=late_batch)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("scenario", ["duplicate-batch", "partial-delivery", "partial-write"])
def test_arrival_order_is_also_vulnerable_to_the_other_incidents(tmp_path, scenario):
    record = run_experiment(ExperimentConfig(scenario, "arrival-order", source="fixture"), tmp_path)
    assert record["execution_status"] == "succeeded"
    assert record["integrity_status"] == record["expected_integrity_status"] == "violated"
