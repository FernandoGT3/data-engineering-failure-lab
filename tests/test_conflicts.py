"""The alert about quarantined events: what it counts, and that it cannot get lost."""

from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from failure_lab import runner
from failure_lab.conflicts import describe_conflicts, open_conflicts
from failure_lab.domain import Batch
from failure_lab.faults import deliver_in_order
from failure_lab.journal import Journal, read_journal
from failure_lab.pipeline import check_conflicts, run_pipeline
from failure_lab.runner import ExperimentConfig
from failure_lab.scenarios import Stage
from failure_lab.transform import StateRejected


@pytest.fixture
def process(tmp_path):
    def run(batches):
        run_pipeline(tmp_path, "resilient", deliver_in_order(batches), [])
        return open_conflicts(tmp_path / "lab.duckdb")

    return run


def test_an_identity_conflict_names_events_versions_and_every_order(
    process, fixture_batches, events
):
    # evt-003 comes again, and now belongs to another order. A third version follows.
    moved = replace(events["evt-003"], order_id="ord-Z")
    third = replace(events["evt-003"], amount_cents=1)
    found = process([*fixture_batches, Batch("batch-004", (moved,)), Batch("batch-005", (third,))])
    assert {k: found[k] for k in ("events", "versions", "orders", "kinds", "deliveries")} == {
        "events": 1,
        "versions": 3,
        "orders": 2,
        "kinds": {"identity": 1},
        "deliveries": [2, 4, 5],
    }
    [listed] = found["listed"]
    assert (listed["event_id"], listed["orders"]) == ("evt-003", ["ord-A", "ord-Z"])
    # Which one is right is not something that the pipeline can know, so it does not say.
    assert not {"winner", "correct", "expected"} & set(listed)
    assert describe_conflicts(found) == (
        "1 events in identity conflict: 3 versions, 2 orders affected"
    )


def test_two_events_with_one_sequence_are_another_kind_of_conflict(
    process, fixture_batches, events
):
    rival = replace(events["evt-003"], event_id="evt-900")
    found = process([*fixture_batches, Batch("batch-004", (rival,))])
    assert (found["events"], found["versions"], found["orders"]) == (2, 2, 1)
    assert found["kinds"] == {"version": 2}
    assert [c["deliveries"] for c in found["listed"]] == [[2], [4]]


def test_a_resent_batch_is_no_conflict(process, fixture_batches):
    found = process([*fixture_batches, fixture_batches[0]])
    assert (found["events"], found["kinds"], found["deliveries"]) == (0, {}, [])


def test_an_alert_that_nobody_raised_is_raised_by_the_next_attempt(
    process, fixture_batches, events, tmp_path
):
    # The first attempt processes the conflict, and dies before it can say so.
    process([*fixture_batches, Batch("batch-004", (replace(events["evt-003"], amount_cents=1),))])
    journal = Journal(tmp_path / "journal.jsonl", 2)
    check_conflicts(tmp_path, journal)
    check_conflicts(tmp_path, journal)  # still open, so still reported
    assert [e["events"] for e in read_journal(tmp_path / "journal.jsonl")] == [1, 1]


def test_nothing_is_open_before_anything_was_transformed(tmp_path):
    run_pipeline(tmp_path, "resilient", [], [])
    assert open_conflicts(tmp_path / "lab.duckdb")["events"] == 0


def test_a_rejected_state_does_not_hide_a_conflict(
    process, fixture_batches, events, tmp_path, monkeypatch
):
    process([*fixture_batches, Batch("batch-004", (replace(events["evt-003"], amount_cents=1),))])

    def reject(*_):
        raise StateRejected("a test failed", ["unique"])

    monkeypatch.setattr(runner, "run_pipeline", reject)
    journal = Journal(tmp_path / "journal.jsonl", 2)
    stage = Stage("after recovery", 0, datetime(2025, 1, 5, tzinfo=UTC))
    config = ExperimentConfig("healthy", "resilient")
    with pytest.raises(StateRejected):
        runner.perform(tmp_path, config, SimpleNamespace(deliveries=[]), stage, journal)
    [entry] = read_journal(tmp_path / "journal.jsonl")
    assert (entry["step"], entry["events"]) == ("conflicts-checked", 1)
