from datetime import datetime, timedelta

import pytest

from failure_lab.expectations import Arrival, assess, delivery_calendar, state_of
from failure_lab.experiment import ExperimentConfig, prepare
from failure_lab.journal import read_journal
from failure_lab.live import move_clock, read_clock, situation
from failure_lab.runner import advance, create_run, run_experiment

CALENDAR = delivery_calendar(["batch-001", "batch-002"])
DUE = CALENDAR[0].expected_at
MINUTE = timedelta(minutes=1)


@pytest.mark.parametrize(
    ("now", "state"),
    [
        (DUE - MINUTE, "not_due"),
        (DUE, "due"),
        (CALENDAR[0].late_after, "due"),
        (CALENDAR[0].late_after + MINUTE, "late"),
        (CALENDAR[0].missing_after, "late"),
        (CALENDAR[0].missing_after + MINUTE, "missing"),
    ],
)
def test_a_batch_that_has_not_arrived_goes_through_the_window(now, state):
    assert state_of(assess(CALENDAR, [], now), "batch-001") == state


@pytest.mark.parametrize(
    ("arrivals", "state", "on_time"),
    [
        ([(DUE, True)], "received", True),
        ([(CALENDAR[0].late_after + MINUTE, True)], "received", False),
        ([(CALENDAR[0].missing_after + MINUTE, True)], "recovered", False),
        ([(DUE, False)], "refused", True),
        ([(DUE, False), (DUE + MINUTE, True)], "recovered", True),
        ([(DUE, True), (DUE + MINUTE, True)], "received", True),
    ],
)
def test_a_batch_that_has_arrived_is_judged_by_what_arrived(arrivals, state, on_time):
    arrivals = [Arrival("batch-001", at, accepted) for at, accepted in arrivals]
    result = assess(CALENDAR, arrivals, DUE + timedelta(days=1))["batch-001"]
    assert (result["state"], result["on_time"]) == (state, on_time)


def test_a_batch_that_nobody_announced_is_never_called_missing():
    much_later = DUE + timedelta(days=365)
    states = assess(CALENDAR, [Arrival("batch-077", DUE, True)], much_later)
    assert state_of(states, "batch-077") == "unannounced"
    assert state_of(states, "batch-099") == "unknown"
    assert set(states) == {"batch-001", "batch-002", "batch-077"}


def test_arrivals_from_the_future_are_ignored():
    arrivals = [Arrival("batch-001", DUE + timedelta(hours=9), True)]
    assert state_of(assess(CALENDAR, arrivals, DUE + MINUTE), "batch-001") == "due"


def test_the_calendar_does_not_depend_on_the_fault():
    calendars = {
        tuple(prepare(ExperimentConfig(scenario, "resilient")).calendar)
        for scenario in ("healthy", "missing-delivery", "partial-delivery", "duplicate-batch")
    }
    assert len(calendars) == 1


def _alerts(record, artifacts_dir):
    journal = read_journal(artifacts_dir / "runs" / record["run_id"] / "journal.jsonl")
    return [e["alerts"] for e in journal if e["step"] == "expectations-checked"]


def test_a_missing_batch_is_detected_and_its_late_arrival_recovers_the_state(tmp_path):
    record = run_experiment(ExperimentConfig("missing-delivery", "resilient"), tmp_path)
    assert _alerts(record, tmp_path) == [{"batch-003": "late"}, {"batch-003": "missing"}, {}]
    assert record["expectations"]["batches"]["batch-003"]["state"] == "recovered"
    assert record["integrity_status"] == "conformant"
    assert record["containment"] == "contained"
    assert record["detection"]["pipeline"] == [
        "delivery late",
        "delivery missing",
        "warning from has_contiguous_sequences",
    ]


def test_a_batch_that_never_arrives_is_reported_but_does_not_block_the_others(tmp_path):
    config = ExperimentConfig("missing-delivery", "resilient", arrival="never")
    record = run_experiment(config, tmp_path)
    last = record["observations"][-1]
    assert record["expectations"]["batches"]["batch-003"]["state"] == "missing"
    # Right for everything that was received, and incomplete all the same.
    assert (last["consistent"], last["deliveries_behind"]) == (True, 0)
    assert last["events_not_received"] > 0
    assert record["integrity_status"] == "violated"
    assert record["expected_integrity_status"] == "violated"


def test_the_baseline_does_not_notice_that_a_batch_is_missing(tmp_path):
    config = ExperimentConfig("missing-delivery", "baseline", arrival="never")
    record = run_experiment(config, tmp_path)
    assert record["execution_status"] == "succeeded"
    assert record["detection"]["pipeline"] == []
    assert record["expectations"] == {}


def test_a_refused_batch_is_not_reported_as_missing(tmp_path):
    config = ExperimentConfig("partial-delivery", "resilient", damage="missing-manifest")
    record = run_experiment(config, tmp_path)
    checks = [
        e["batches"]["batch-003"]["state"]
        for e in read_journal(tmp_path / "runs" / record["run_id"] / "journal.jsonl")
        if e["step"] == "expectations-checked"
    ]
    assert checks == ["refused", "recovered"]


def test_a_live_run_only_does_what_is_due(tmp_path):
    config = ExperimentConfig("missing-delivery", "resilient")
    run_dir = create_run(config, tmp_path, live=True)
    experiment = prepare(config)
    start, seen, records = read_clock(run_dir), [], []
    for hours in (1.0, 1.1, 2.0, 3.6, 3.7, 6.5):
        move_clock(run_dir, start + timedelta(hours=hours))
        seen.append(situation(run_dir, experiment, read_clock(run_dir)).split(":", 1)[1])
        records.append(advance(run_dir))
    assert seen == [
        "1-received",
        "1-received",
        "2-received",
        "2-received:batch-003-late",
        "2-received:batch-003-late",
        "4-received:batch-003-missing",
    ]
    assert {r["execution_status"] for r in records} == {"in_progress"}
    move_clock(run_dir, experiment.deliveries[-1].received_at)
    final = advance(run_dir)
    assert (final["execution_status"], final["integrity_status"]) == ("succeeded", "conformant")
    assert final["containment"] == "contained"


def test_the_clock_cannot_go_back_and_belongs_to_live_runs_only(tmp_path):
    live = create_run(ExperimentConfig("healthy", "resilient"), tmp_path, live=True)
    move_clock(live, datetime(2025, 1, 10, 5))
    with pytest.raises(ValueError, match="cannot go back"):
        move_clock(live, datetime(2025, 1, 10, 4))
    with pytest.raises(ValueError, match="not driven by a clock"):
        move_clock(create_run(ExperimentConfig("healthy", "resilient"), tmp_path), DUE)
    with pytest.raises(ValueError, match="cannot be driven by a clock"):
        create_run(ExperimentConfig("partial-write", "resilient"), tmp_path, live=True)
