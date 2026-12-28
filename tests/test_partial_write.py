"""F04: attempts that die halfway, and what resuming does to the data."""

import pytest

from failure_lab import runner
from failure_lab.database import connect
from failure_lab.domain import Batch
from failure_lab.faults import deliver_in_order
from failure_lab.interruption import FAIL_POINTS, InjectedFault, Interruption
from failure_lab.oracle import derive_ground_truth
from failure_lab.pipeline import run_pipeline
from failure_lab.runner import ExperimentConfig, run_experiment
from failure_lab.transform import TransformError
from failure_lab.validation import compare_states, read_state


def _run(tmp_path, strategy, **options):
    return run_experiment(
        ExperimentConfig("partial-write", strategy, source="fixture", **options), tmp_path
    )


def _assert_resilient_recovery(record, visible_at_once):
    interrupted, recovered, repeated = record["observations"]
    assert record["integrity_status"] == "conformant"
    assert record["containment"] == "contained"
    assert record["recovery"] == "succeeded"
    # Stale is acceptable, inconsistent is not.
    assert interrupted["consistent"]
    assert interrupted["deliveries_behind"] == (0 if visible_at_once else 1)
    assert recovered["deliveries_behind"] == 0
    # Recovering again finds nothing to do: same rows, same publication.
    assert repeated["state_sha256"] == recovered["state_sha256"]
    assert repeated["layers"] == recovered["layers"]
    assert record["metrics"]["repeated_event_rows_in_bronze"] == 0


@pytest.mark.parametrize("point", FAIL_POINTS)
def test_resilient_survives_a_kill_at_every_point(tmp_path, point):
    record = _run(tmp_path, "resilient", fail_point=point)

    assert [a["outcome"] for a in record["attempts"]] == ["killed", "completed", "completed"]
    assert record["attempts"][0]["last_step"] == {
        "step": "fault-injected",
        "delivery_seq": 2,
        "point": point,
        "mode": "kill",
    }
    _assert_resilient_recovery(record, visible_at_once=point == "after-publish")
    assert record["metrics"]["publications"] == 3  # one per delivery, none repeated


@pytest.mark.parametrize("point", ["before-bronze-commit", "before-publish"])
def test_resilient_survives_an_exception_inside_a_transaction(tmp_path, point):
    record = _run(tmp_path, "resilient", fail_point=point, fail_mode="exception")
    assert [a["outcome"] for a in record["attempts"]] == ["raised", "completed", "completed"]
    _assert_resilient_recovery(record, visible_at_once=False)


def test_a_crash_before_anything_was_published_shows_consumers_nothing(tmp_path):
    record = _run(tmp_path, "resilient", fail_point="after-silver", fail_delivery=1)
    assert record["observations"][0]["visible"]["rows"]["orders"] == 0
    assert record["observations"][0]["layers"]["publication"] is None
    _assert_resilient_recovery(record, visible_at_once=False)


def test_recovery_can_itself_be_interrupted_repeatedly(tmp_path, fixture_batches):
    deliveries = deliver_in_order(fixture_batches)
    for point in ("before-bronze-commit", "after-bronze", "before-publish", "after-publish"):
        with pytest.raises(InjectedFault):
            run_pipeline(tmp_path, "resilient", deliveries, [], Interruption(2, point, "exception"))
    journal = []
    run_pipeline(tmp_path, "resilient", deliveries, journal)

    assert [e["delivery_seq"] for e in journal if e["step"] == "completed"] == [3]
    state = read_state(tmp_path / "lab.duckdb", "published")
    assert compare_states(derive_ground_truth(fixture_batches), state) == []


def test_baseline_loses_the_interrupted_delivery_when_it_resumes(tmp_path):
    record = _run(tmp_path, "baseline", fail_point="after-bronze")
    interrupted, recovered, repeated = record["observations"]

    # The crash itself did no harm. Resuming did, and reported success.
    assert interrupted["consistent"]
    assert interrupted["deliveries_behind"] == 1
    assert not recovered["consistent"]
    assert recovered["events_missing"] == 3
    assert recovered["layers"]["bronze"] == [1, 2, 3]  # the events are in Bronze, but not beyond
    assert repeated["state_sha256"] == recovered["state_sha256"]  # trying again does not help
    assert [a["outcome"] for a in record["attempts"]] == ["killed", "completed", "completed"]
    assert record["integrity_status"] == "violated"
    assert record["recovery"] == "failed"


def test_baseline_exposes_silver_and_gold_that_disagree(tmp_path):
    record = _run(tmp_path, "baseline", fail_point="after-silver")
    interrupted, recovered, _ = record["observations"]
    assert not interrupted["consistent"]
    assert set(interrupted["divergence_counts"]) == {
        "daily_revenue.missing",
        "daily_revenue.wrong_content",
    }
    # The next delivery rebuilds Gold, which repairs the state by accident.
    assert recovered["consistent"]
    assert record["containment"] == "exposed"
    assert record["integrity_status"] == "conformant"


def test_baseline_never_repairs_gold_if_the_last_delivery_was_interrupted(tmp_path):
    record = _run(tmp_path, "baseline", fail_point="after-silver", fail_delivery=3)
    assert [o["consistent"] for o in record["observations"]] == [False, False, False]
    assert record["integrity_status"] == record["expected_integrity_status"] == "violated"


@pytest.mark.parametrize("point", ["before-bronze-commit", "after-publish"])
def test_not_every_interruption_harms_the_baseline(tmp_path, point):
    record = _run(tmp_path, "baseline", fail_point=point)
    assert record["integrity_status"] == record["expected_integrity_status"] == "conformant"
    assert record["containment"] == "contained"


def test_a_state_that_fails_its_dbt_tests_is_not_published(tmp_path, fixture_batches):
    """The gate, independent of any known incident: Silver silently lacks a row of Bronze."""
    deliveries = deliver_in_order(fixture_batches)
    database = tmp_path / "lab.duckdb"
    run_pipeline(tmp_path, "resilient", deliveries[:1], [])
    with connect(database) as connection:
        connection.execute(
            "insert into bronze.order_events select * replace ('evt-lost' as event_id) "
            "from bronze.order_events limit 1"
        )
    for _ in range(2):  # retrying does not get around the gate either
        with pytest.raises(TransformError, match="contains_every_bronze_event"):
            run_pipeline(tmp_path, "resilient", deliveries, [])
    truth = derive_ground_truth([Batch("batch-001", fixture_batches[0].events)])
    assert compare_states(truth, read_state(database, "published")) == []


def test_an_attempt_that_should_have_been_interrupted_but_was_not_is_a_failure(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(runner, "_run_isolated", lambda *_: "completed")
    record = _run(tmp_path, "resilient")
    assert record["execution_status"] == "failed"
    assert record["integrity_status"] == "not_evaluated"
    assert "should have been killed" in record["error"]


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"fail_point": "nowhere"}, "fail point"),
        ({"fail_delivery": 4}, "fail delivery"),
        ({"fail_point": "after-silver", "fail_mode": "exception"}, "after-silver"),
    ],
)
def test_impossible_interruptions_are_rejected_before_running(tmp_path, options, message):
    with pytest.raises(ValueError, match=message):
        _run(tmp_path, "resilient", **options)
    assert list(tmp_path.iterdir()) == []
