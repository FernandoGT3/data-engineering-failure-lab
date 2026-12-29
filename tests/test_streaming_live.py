"""The streaming lab against real services. Start them first, and ask for these tests:

    uv run failure-lab streaming up
    FAILURE_LAB_STREAMING=1 uv run pytest tests/test_streaming_live.py

They are skipped otherwise, so the tests of the batch lab need neither Docker nor these packages.
"""

import json
import os
from pathlib import Path

import pytest

if not os.environ.get("FAILURE_LAB_STREAMING"):
    pytest.skip("needs FAILURE_LAB_STREAMING=1 and running services", allow_module_level=True)

from confluent_kafka import KafkaException, TopicPartition

from failure_lab.journal import read_journal
from failure_lab.streaming import capture as capturing
from failure_lab.streaming import services
from failure_lab.streaming.consumer import Reader
from failure_lab.streaming.experiment import Judge, Options, _views, run_cases
from failure_lab.streaming.records import change_identity
from failure_lab.streaming.reference import digest
from failure_lab.streaming.scenarios import CASES, STRATEGIES

# One worker, because one of the faults stops Kafka Connect for everybody.
pytestmark = pytest.mark.xdist_group("streaming")

CELLS = [(case, strategy) for case in CASES for strategy in STRATEGIES]


@pytest.fixture(scope="module")
def evaluated(tmp_path_factory) -> dict:
    root = tmp_path_factory.mktemp("streaming")
    results = run_cases(CASES, STRATEGIES, Options(seed=1), root)
    return {(r["case"], r["strategy"]): r for r in results}


@pytest.fixture(scope="module")
def captured(tmp_path_factory):
    with services.exclusive_use():
        done = capturing.capture("steady", 7, 6, tmp_path_factory.mktemp("capture"))
    yield done
    with services.exclusive_use():
        capturing.release(done.name)


@pytest.mark.parametrize(("case", "strategy"), CELLS)
def test_the_outcome_is_the_documented_one(case, strategy, evaluated):
    result = evaluated[case, strategy]
    assert result["reported_success"]
    assert result["integrity_status"] == (
        "conformant" if strategy in CASES[case].correct else "violated"
    )
    assert result["hypothesis"]["held"]
    assert (result["views"]["wrong"] == 0) == (strategy in CASES[case].correct)


@pytest.mark.parametrize(("case", "strategy"), [c for c in CELLS if CASES[c[0]].kill_after])
def test_the_process_really_dies_where_the_case_says(case, strategy, evaluated):
    result = evaluated[case, strategy]
    first, second = result["attempts"]
    assert (first["exit_code"], second["exit_code"]) == (-9, 0)
    lines = read_journal(Path(result["evidence"]) / "journal.jsonl")
    before, last = [x for x in lines if x["attempt"] == 1][-2:]
    assert (before["step"], last["step"]) == (CASES[case].kill_after, "fault-injected")
    assert before["group"] == last["group"]
    pids = {x["pid"] for x in lines if x["step"] == "started"}
    assert len(pids) == 2
    # What Kafka says about the group, against the last confirmation that the consumer received.
    confirmed = [x["offsets"] for x in lines if x["attempt"] == 1 and x["step"] == "acknowledged"]
    assert first["confirmed"] == confirmed[-1]


def test_progress_and_effects_after_the_crash(evaluated):
    def after_crash(case, strategy):
        return evaluated[case, strategy]["attempts"][0]["progress"]

    for case in ("crash-applied", "crash-acknowledged"):
        assert after_crash(case, "commit-first") == "fewer effects than progress"
    assert after_crash("crash-persisted", "persist-first") == "more effects than progress"
    for case in (name for name in CASES if CASES[name].kill_after):
        for strategy in ("checkpoint", "resilient"):
            assert after_crash(case, strategy) == "in step"


def test_the_sink_recognizes_what_it_reads_again(evaluated):
    def outcomes(case, strategy):
        return evaluated[case, strategy]["records"]["outcomes"]

    for strategy in ("checkpoint", "resilient"):
        assert outcomes("crash-persisted", strategy)["known offset"] == 10
        again = evaluated["rewind", strategy]["records"]["received_again"]
        assert outcomes("rewind", strategy)["known offset"] == again > 0
    assert outcomes("reemission", "resilient")["known change"] > 0
    assert "known change" not in outcomes("reemission", "checkpoint")
    # None of these records was received twice. They are different records of the same changes.
    assert evaluated["reemission", "resilient"]["records"]["received_again"] == 0


def test_debezium_repeats_only_what_came_after_its_saved_position(evaluated):
    directory = Path(evaluated["reemission", "resilient"]["evidence"]).parents[1]
    found = json.loads((directory / "identities.json").read_text())
    assert 0 < found["repeated_records"] < found["changes"]
    assert found["candidates"]["topic, key, LSN"] == {"hidden": 0, "repeated": 0}


def test_the_evidence_has_no_password_and_nothing_is_left_in_the_services(evaluated):
    root = Path(evaluated["healthy", "resilient"]["evidence"]).parents[2]
    names = {json.loads(p.read_text())["name"] for p in root.glob("*/capture.json")}
    assert len(names) == 2
    password = services._password()
    for path in root.rglob("*"):
        if path.is_file():
            assert password.encode() not in path.read_bytes(), path
    with services.database() as db:
        slots = db.execute("select slot_name from pg_replication_slots").fetchall()
        databases = db.execute("select datname from pg_database").fetchall()
    assert names.isdisjoint(name for (name,) in [*slots, *databases])
    assert names.isdisjoint(services.connect_api("GET", "/connectors"))
    admin = services.kafka_admin()
    groups = [g.group_id for g in admin.list_consumer_groups().result(20).valid]
    left = [*admin.list_topics(timeout=20).topics, *groups]
    assert not [x for x in left if x.partition(".")[0] in names]


def test_the_services_are_used_by_one_capture_at_a_time_and_never_taken_over(monkeypatch):
    with services.exclusive_use(), services.database() as other:
        query = "select pg_try_advisory_lock(hashtext(%s))"
        assert other.execute(query, [services.PROJECT]).fetchone() == (False,)
    monkeypatch.setattr(services, "_password", lambda: "of-another-checkout")
    with pytest.raises(services.ServicesError, match="another checkout"):
        services.up()


def test_a_log_that_lacks_a_change_is_refused(captured):
    truth = captured.changes
    source = {t: rows for t, rows in Judge(captured).truth.items() if t in capturing.KEYS}
    capturing._require_complete(truth, captured.records, source)
    lost = next(r for r in captured.records if r.value is not None)
    with pytest.raises(services.ServicesError, match="1 changes missing"):
        capturing._require_complete(truth, [r for r in captured.records if r is not lost], source)
    with pytest.raises(services.ServicesError, match="PostgreSQL disagree"):
        capturing._require_complete(truth, captured.records, {**source, "orders": []})
    assert captured.facts["fence"]["saved_position"] >= captured.facts["fence"]["lsn"]


def test_a_reader_takes_turns_and_stops_at_the_end_of_the_log(captured, tmp_path):
    target = captured.directory / "target.json"
    consumer = capturing._reader()
    reader = Reader(consumer, dict.fromkeys(captured.target, 0), target)
    groups = []
    while group := reader.next_group(4):
        groups.append(group)
    consumer.close()
    assert [len(group) for group in groups[:-1]] == [4] * (len(groups) - 1)
    assert sorted((r.place, r.offset) for g in groups for r in g) == [
        (r.place, r.offset) for r in captured.records
    ]
    assert len({r.place for r in groups[0]}) == 4
    assert reader.lag() == 0


def test_a_position_that_kafka_does_not_have_is_an_error(captured):
    consumer = capturing._reader()
    place = next(iter(captured.target))
    consumer.assign([TopicPartition(*place, 1_000_000)])
    with pytest.raises((KafkaException, services.ServicesError)):

        def polled() -> None:
            message = consumer.poll(0.5)
            if message is not None and message.error():
                raise KafkaException(message.error())

        services.wait_until("an error", polled, 20)
    consumer.close()


def test_being_late_is_not_wrong_but_skipping_is(captured):
    judge = Judge(captured)
    first = next(r for r in captured.records if change_identity(r))
    received = {"step": "received", "next": [[*first.place, first.offset + 1]]}
    before = digest(judge.after({}))
    after = digest(judge.after({first.place: first.offset + 1}))

    def wrong(*lines):
        return _views(list(lines), judge)["wrong"]

    assert wrong(received, {"step": "persisted", "state": after}) == 0
    assert wrong(received, {"step": "persisted", "state": before}) == 1
    # Received, and lost by a crash. The next attempt begins before it, or after it.
    end = {"step": "finished", "state": before}
    assert wrong(received, {"step": "started", "start": []}, end) == 0
    assert wrong(received, {"step": "started", "start": received["next"]}, end) == 1
