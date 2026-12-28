"""F03: deliveries that do not contain what their producer sent."""

from dataclasses import replace

import pytest

from failure_lab.domain import Delivery
from failure_lab.faults import DAMAGES, damage_and_resend, deliver_in_order
from failure_lab.interruption import InjectedFault, Interruption
from failure_lab.oracle import derive_ground_truth
from failure_lab.pipeline import run_pipeline
from failure_lab.runner import ExperimentConfig, run_experiment
from failure_lab.validation import compare_states, read_state


def _run(tmp_path, strategy, **options):
    return run_experiment(
        ExperimentConfig("partial-delivery", strategy, source="fixture", **options), tmp_path
    )


def _published(run_dir):
    return read_state(run_dir / "lab.duckdb", "published")


@pytest.mark.parametrize("damage", DAMAGES)
def test_resilient_holds_publication_until_the_batch_is_whole(tmp_path, damage):
    record = _run(tmp_path, "resilient", damage=damage)
    before, after = record["observations"]

    # batch-003 arrived intact and was processed, but publishing it would hide the gap.
    assert before["consistent"]
    assert before["deliveries_behind"] == 2
    assert before["layers"]["bronze"] == [1, 3]
    assert before["layers"]["transformed"] == [1, 3]
    assert before["layers"]["publication"]["through_delivery_seq"] == 1
    assert after["deliveries_behind"] == 0
    assert after["layers"]["publication"] == {"generation": 2, "through_delivery_seq": 4}
    assert record["integrity_status"] == "conformant"
    assert record["containment"] == "contained"
    assert record["recovery"] == "succeeded"

    refused = record["deliveries"][1]
    assert refused["injected_fault"] == "F03"
    assert refused["verdict"] in ("rejected", "unverifiable")
    assert refused["reasons"]
    evidence = tmp_path / "runs" / record["run_id"] / "landing" / "0002-batch-002"
    assert evidence.is_dir()
    assert [d["verdict"] for d in record["deliveries"]].count("accepted") == 3


def test_baseline_publishes_a_partial_batch_and_the_resend_makes_it_worse(tmp_path):
    record = _run(tmp_path, "baseline", damage="partial")
    before, after = record["observations"]
    assert not before["consistent"]
    assert before["events_missing"] == 2
    assert after["events_missing"] == 0
    assert record["divergence_counts"] == {
        "daily_revenue.wrong_content": 1,
        "order_events.wrong_multiplicity": 1,
        "orders.wrong_multiplicity": 1,
    }
    assert record["execution_status"] == "succeeded"
    assert record["integrity_status"] == "violated"
    assert record["recovery"] == "failed"


def test_baseline_treats_a_missing_file_as_an_empty_batch(tmp_path):
    record = _run(tmp_path, "baseline", damage="missing-file")
    before, after = record["observations"]
    assert not before["consistent"]
    assert before["events_missing"] == 3
    assert after["consistent"]  # nothing was loaded before, so the resend adds up
    assert record["containment"] == "exposed"


def test_an_unverifiable_delivery_may_have_been_fine(tmp_path):
    """The cost of caution: here the baseline was right and current, and resilient was not."""
    record = _run(tmp_path, "baseline", damage="missing-manifest")
    assert record["observations"][0]["deliveries_behind"] == 0
    assert record["integrity_status"] == "violated"  # the resend still duplicates the batch


def test_a_damaged_replay_of_a_complete_batch_also_blocks_until_resent(tmp_path, fixture_batches):
    """It might have carried something new. The lab prefers stale data to an unnoticed loss."""
    first, second, third = deliver_in_order(fixture_batches)
    later = first.received_at
    damaged = Delivery(4, second.batch, later, damage="partial")
    replay = replace(third, delivery_seq=5)
    resent = replace(second, delivery_seq=6)
    truth = derive_ground_truth(fixture_batches)

    journal = []
    run_pipeline(tmp_path, "resilient", [first, second, third, damaged, replay], journal)
    withheld = [e for e in journal if e["step"] == "withheld"]
    assert [b["delivery_seq"] for e in withheld for b in e["blockers"]] == [4]
    assert compare_states(truth, _published(tmp_path)) == []

    journal = []
    run_pipeline(tmp_path, "resilient", [first, second, third, damaged, replay, resent], journal)
    assert [e["delivery_seq"] for e in journal if e["step"] == "published"] == [6]
    assert compare_states(truth, _published(tmp_path)) == []


def test_a_resend_that_was_accepted_but_not_transformed_does_not_unblock(tmp_path, fixture_batches):
    """F03 and F04 together. Unblocking on acceptance alone would publish a state with a hole."""
    deliveries = damage_and_resend(deliver_in_order(fixture_batches), 2, "partial")
    only_first = derive_ground_truth(fixture_batches[:1])

    with pytest.raises(InjectedFault):
        run_pipeline(
            tmp_path, "resilient", deliveries, [], Interruption(4, "after-bronze", "exception")
        )
    # The resumed attempt passes delivery 3 again while delivery 4 is still half processed.
    with pytest.raises(InjectedFault):
        run_pipeline(
            tmp_path, "resilient", deliveries, [], Interruption(4, "after-bronze", "exception")
        )
    assert compare_states(only_first, _published(tmp_path)) == []

    run_pipeline(tmp_path, "resilient", deliveries, [])
    assert compare_states(derive_ground_truth(fixture_batches), _published(tmp_path)) == []


@pytest.mark.parametrize(
    ("options", "message"),
    [({"damage": "gremlins"}, "damage"), ({"damage_batch": 9}, "damaged batch")],
)
def test_impossible_damages_are_rejected_before_running(tmp_path, options, message):
    with pytest.raises(ValueError, match=message):
        _run(tmp_path, "resilient", **options)
    assert list(tmp_path.iterdir()) == []


def test_a_batch_with_a_single_event_cannot_be_partial(fixture_batches):
    single = replace(fixture_batches[0], events=fixture_batches[0].events[:1])
    with pytest.raises(ValueError, match="single event"):
        damage_and_resend(deliver_in_order([single]), 1, "partial")
