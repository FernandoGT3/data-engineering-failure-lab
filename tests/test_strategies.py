"""The dbt models, exercised end to end through the real pipeline."""

import random
from dataclasses import astuple, replace
from datetime import date

import pytest

from failure_lab.domain import Batch
from failure_lab.faults import deliver_in_order
from failure_lab.generator import generate_batches
from failure_lab.oracle import derive_ground_truth
from failure_lab.pipeline import run_pipeline
from failure_lab.transform import run_dbt
from failure_lab.validation import compare_states, read_state


def _order(state, order_id):
    return [row for row in state["orders"] if row[0] == order_id]


@pytest.mark.parametrize("strategy", ["baseline", "resilient"])
def test_healthy_deliveries_reach_the_ground_truth(materialize, fixture_batches, strategy):
    state = materialize(strategy, fixture_batches)
    assert compare_states(derive_ground_truth(fixture_batches), state) == []


def test_baseline_duplicates_replayed_events_and_inflates_revenue(materialize, fixture_batches):
    state = materialize("baseline", [*fixture_batches, fixture_batches[1]])

    divergences = compare_states(derive_ground_truth(fixture_batches), state)
    assert {(d.relation, d.kind, d.key) for d in divergences} == {
        ("order_events", "wrong_multiplicity", ("evt-003",)),
        ("order_events", "wrong_multiplicity", ("evt-004",)),
        ("order_events", "wrong_multiplicity", ("evt-005",)),
        # Only ord-A: ord-B and ord-C were updated after the replayed batch, which hides the bug.
        ("orders", "wrong_multiplicity", ("ord-A",)),
        ("daily_revenue", "wrong_content", (date(2025, 1, 1),)),
    }
    assert (date(2025, 1, 1), 3, 3, 0, 24500) in state["daily_revenue"]  # truth: 14500


def test_replay_can_corrupt_silver_while_gold_stays_correct(materialize, fixture_batches):
    """Every order in batch-001 has a later event, so only the event table shows the damage."""
    state = materialize("baseline", [*fixture_batches, fixture_batches[0]])
    divergences = compare_states(derive_ground_truth(fixture_batches), state)
    assert {(d.relation, d.kind, d.key) for d in divergences} == {
        ("order_events", "wrong_multiplicity", ("evt-001",)),
        ("order_events", "wrong_multiplicity", ("evt-002",)),
    }


@pytest.mark.parametrize("position", [0, 1, 2])
def test_resilient_absorbs_the_replay_of_any_batch(materialize, fixture_batches, position):
    state = materialize("resilient", [*fixture_batches, fixture_batches[position]])
    assert compare_states(derive_ground_truth(fixture_batches), state) == []


def test_resilient_absorbs_every_batch_replayed_in_random_order(materialize):
    batches = generate_batches(seed=3, orders=30, batches=3)
    deliveries = [*batches, *batches]
    random.Random(0).shuffle(deliveries)
    state = materialize("resilient", deliveries)
    assert compare_states(derive_ground_truth(batches), state) == []


def test_resilient_reprocessing_the_same_delivery_changes_nothing(tmp_path, fixture_batches):
    run_pipeline(tmp_path, "resilient", deliver_in_order(fixture_batches), [])
    before = read_state(tmp_path / "lab.duckdb", "resilient")
    for delivery_seq in (2, 3):
        run_dbt(tmp_path / "lab.duckdb", "resilient", delivery_seq, tmp_path / "dbt")
    assert read_state(tmp_path / "lab.duckdb", "resilient") == before


def test_resilient_applies_the_new_part_of_a_partially_repeated_batch(
    materialize, fixture_batches, events
):
    """Skipping known batch ids would lose evt-009; identity has to be checked per event."""
    new = replace(events["evt-008"], event_id="evt-009", sequence=2, event_type="order_paid")
    overlapping = Batch("batch-003", (*fixture_batches[2].events, new))
    state = materialize("resilient", [*fixture_batches, overlapping])

    truth = derive_ground_truth([*fixture_batches, Batch("batch-004", (new,))])
    assert compare_states(truth, state) == []


def test_resilient_keeps_an_update_that_changes_only_the_sequence(
    materialize, fixture_batches, events
):
    """Same order, same values, new event_id: an update, not a retransmission."""
    touch = replace(events["evt-008"], event_id="evt-009", sequence=2)
    batches = [*fixture_batches, Batch("batch-004", (touch,))]
    state = materialize("resilient", batches)

    assert compare_states(derive_ground_truth(batches), state) == []
    assert _order(state, "ord-D") == [
        ("ord-D", "placed", 2, "evt-009", date(2025, 1, 3), 2000, False)
    ]


def test_conflicting_content_for_an_event_is_quarantined_not_resolved(
    materialize, fixture_batches, events
):
    original = events["evt-003"]  # ord-A paid, 100.00
    conflicting = replace(original, amount_cents=99900)
    late = Batch("batch-004", (conflicting,))
    state = materialize("resilient", [*fixture_batches, late])

    # Both versions are kept as evidence and neither one drives the order.
    assert sorted(state["quarantined_events"]) == sorted([astuple(original), astuple(conflicting)])
    assert "evt-003" not in {row[0] for row in state["order_events"]}
    assert _order(state, "ord-A") == [
        ("ord-A", "placed", 1, "evt-001", date(2025, 1, 1), 10000, True)
    ]
    assert (date(2025, 1, 1), 2, 1, 0, 4500) in state["daily_revenue"]
    assert _order(state, "ord-B")[0][-1] is False


def test_conflict_outcome_does_not_depend_on_which_version_arrives_first(
    materialize, fixture_batches, events
):
    conflict = Batch("batch-004", (replace(events["evt-003"], amount_cents=99900),))
    last = materialize("resilient", [*fixture_batches, conflict])
    first = materialize("resilient", [conflict, *fixture_batches])
    assert compare_states(last, first) == []


def test_conflict_that_names_another_order_flags_both(materialize, fixture_batches, events):
    moved = replace(events["evt-003"], order_id="ord-Z")
    state = materialize("resilient", [*fixture_batches, Batch("batch-004", (moved,))])

    assert _order(state, "ord-A") == [
        ("ord-A", "placed", 1, "evt-001", date(2025, 1, 1), 10000, True)
    ]
    # Nothing undisputed is known about ord-Z, and the lab says so instead of dropping it.
    assert _order(state, "ord-Z") == [("ord-Z", None, None, None, None, None, True)]
    assert sum(row[1] for row in state["daily_revenue"]) == 4


def test_two_events_claiming_the_same_sequence_are_both_quarantined(
    materialize, fixture_batches, events
):
    rival = replace(events["evt-003"], event_id="evt-900", event_type="order_cancelled")
    state = materialize("resilient", [*fixture_batches, Batch("batch-004", (rival,))])

    assert {row[0] for row in state["quarantined_events"]} == {"evt-003", "evt-900"}
    assert _order(state, "ord-A") == [
        ("ord-A", "placed", 1, "evt-001", date(2025, 1, 1), 10000, True)
    ]
