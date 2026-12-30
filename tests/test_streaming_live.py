"""The streaming lab against real services. Start them first, and ask for these tests:

    uv run failure-lab streaming up
    FAILURE_LAB_STREAMING=1 uv run pytest tests/test_streaming_live.py

They are skipped otherwise, so the tests of the batch lab need neither Docker nor these packages.
"""

import itertools
import json
import os
import threading
from collections import Counter
from pathlib import Path

import pytest

if not os.environ.get("FAILURE_LAB_STREAMING"):
    pytest.skip("needs FAILURE_LAB_STREAMING=1 and running services", allow_module_level=True)

from confluent_kafka import KafkaException, TopicPartition

from failure_lab.journal import read_journal
from failure_lab.streaming import capture as capturing
from failure_lab.streaming import services
from failure_lab.streaming.consumer import Reader
from failure_lab.streaming.experiment import Judge, _views, run_cases
from failure_lab.streaming.records import change_identity
from failure_lab.streaming.scenarios import CASES, CELLS, RECORDS, STRATEGIES, TRANSACTIONS, Options
from failure_lab.streaming.tables import digest

# One worker, because one of the faults stops Kafka Connect for everybody.
pytestmark = pytest.mark.xdist_group("streaming")


@pytest.fixture(scope="module")
def evaluated(tmp_path_factory) -> dict:
    root = tmp_path_factory.mktemp("streaming")
    results = run_cases(CELLS, Options(seed=1), root)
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
    outcome = CASES[case].documented(strategy)
    assert result["outcome"] == outcome
    assert result["hypothesis"]["as_documented"]
    assert result["hypothesis"]["held"] == (strategy not in CASES[case].refuted)
    assert result["reported_success"] == (outcome != "unproven")
    assert result["attempts"][-1]["lag"] == 0
    assert (result["integrity_status"] == "conformant") == (outcome == "right")
    if CASES[case].history and strategy != "complete":
        assert (result["views"]["wrong"] == 0) == (outcome != "wrong")


@pytest.mark.parametrize(("case", "strategy"), [c for c in CELLS if CASES[c[0]].kill_after])
def test_the_process_really_dies_where_the_case_says(case, strategy, evaluated):
    result = evaluated[case, strategy]
    first, *others = result["attempts"]
    last_exit = 4 if CASES[case].documented(strategy) == "unproven" else 0
    # Where records expired, the second attempt refuses to skip them, and the third is told to.
    assert first["exit_code"] == -9
    assert [a["exit_code"] for a in others] == [1] * CASES[case].expire + [last_exit]
    lines = read_journal(Path(result["evidence"]) / "journal.jsonl")
    before, last = [x for x in lines if x["attempt"] == 1][-2:]
    assert (before["step"], last["step"]) == (CASES[case].kill_after, "fault-injected")
    assert before["group"] == last["group"]
    pids = {x["pid"] for x in lines if x["step"] == "started"}
    assert len(pids) == len(result["attempts"])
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
        for strategy in ("checkpoint", "resilient", *TRANSACTIONS):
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


@pytest.mark.parametrize("case", [name for name, case in CASES.items()])
def test_what_a_reader_may_see(case, evaluated):
    """The promises of the strategies, looked at after every commit of every sink."""
    ordered = evaluated[case, "ordered"]
    assert ordered["views"]["never_in_source"] == 0
    assert not evaluated[case, "complete"]["views"]["torn"]
    for strategy in set(CASES[case].strategies) & {*RECORDS}:
        assert evaluated[case, strategy]["views"]["never_in_source"] > 0
    assert ordered["held_back"]["changes"] > 0  # the price


def test_whole_transactions_out_of_order_show_states_that_never_existed(evaluated):
    seen = sum(evaluated[case, "complete"]["views"]["never_in_source"] for case in CASES)
    assert seen > 0


@pytest.mark.parametrize(("case", "strategy"), CELLS)
def test_reconciliation_agrees_with_the_reference_that_it_does_not_know(case, strategy, evaluated):
    result = evaluated[case, strategy]
    assert any(result["reconciliation"]["end"].values()) == (result["outcome"] != "right")


def test_only_a_state_of_the_source_can_be_reconciled_while_reading(evaluated):
    points = [
        evaluated[case, "ordered"]["reconciliation"]["middle"]
        for case in ("healthy", "crash-writing", "rewind", "reemission", "lifecycle")
    ]
    assert not any(any(point.values()) for point in points)
    # The others never stood where the source stood at that moment. Every comparison would alarm.
    for strategy in RECORDS:
        assert "middle" not in evaluated["rewind", strategy]["reconciliation"]
        assert evaluated["rewind", strategy]["views"]["same_as_middle"] == 0


def test_records_that_expired_are_missed_silently_or_not(evaluated):
    for strategy in CASES["expired-records"].strategies:
        result = evaluated["expired-records", strategy]
        assert result["records"]["skipped"] > 0
        lines = read_journal(Path(result["evidence"]) / "journal.jsonl")
        assert {"records-expired", "records-skipped"} <= {x["step"] for x in lines}
        waiting = result["unproven"].get("transactions", [])
        assert bool(waiting) == (strategy in TRANSACTIONS)
        if waiting:
            assert any(not t["whole"] for t in waiting)


def _log(evaluated, case) -> list[dict]:
    path = Path(evaluated[case, "ordered"]["evidence"]).parents[1] / "log.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_the_snapshots_were_taken_and_interrupted_as_the_cases_say(evaluated):
    found = {}
    for case in ("snapshot", "snapshot-interrupted", "snapshot-repeated"):
        log = _log(evaluated, case)
        notices = Counter(r["value"]["type"] for r in log if r["topic"].endswith(".notifications"))
        rows = {
            r["value"]["source"]["lsn"] for r in log if r["value"] and r["value"].get("op") == "r"
        }
        changes = [r["value"] for r in log if r["value"] and r["value"].get("op") in ("c", "u")]
        late = [c for c in changes if c["source"]["lsn"] < max(rows)]
        found[case] = (notices["STARTED"], notices["COMPLETED"], len(rows), bool(late))
    assert found == {
        "snapshot": (1, 1, 1, False),
        "snapshot-interrupted": (2, 1, 2, True),
        "snapshot-repeated": (2, 2, 2, True),
    }


def test_deletes_and_tombstones_were_sent_again(evaluated):
    tables = ("orders", "order_items")
    log = [r for r in _log(evaluated, "lifecycle-reemission") if r["topic"].endswith(tables)]
    deletes = Counter(
        (r["topic"], json.dumps(r["key"]), r["value"]["source"]["lsn"])
        for r in log
        if r["value"] and r["value"]["op"] == "d"
    )
    assert max(deletes.values()) == 2
    assert sum(r["value"] is None for r in log) == deletes.total()


def test_a_capture_that_waits_for_its_turn_does_not_open_the_gate(tmp_path):
    """Its lock looked like the one that holds the snapshot, so changes came before the reading."""
    with services.exclusive_use():

        def wait() -> None:
            with services.exclusive_use():
                pass

        other = threading.Thread(target=wait)
        other.start()
        with services.database() as db:
            query = "select 1 from pg_locks where locktype = 'advisory' and not granted"
            services.wait_until("the other one waits", lambda: db.execute(query).fetchone())
        done = capturing.capture("snapshot", 3, 8, tmp_path)  # refuses a log without them
        capturing.release(done.name)
    other.join()


def test_kafka_connect_uses_the_settings_of_this_lab():
    """The image used until version 0.2.0 replaced one of them, and nothing noticed: positions were
    saved every minute, while the documentation said every hour."""
    text = services.CONNECT_FILE.read_text().split("<<'EOF'")[1].split("\nEOF\n")[0]
    wanted = dict(line.split("=", 1) for line in text.splitlines()[1:] if line[0] != "#")
    log = services.compose("logs", "--no-log-prefix", "connect", capture=True)
    block = log.split("DistributedConfig values:")[-1].splitlines()[1:]
    lines = itertools.takewhile(lambda line: line.startswith("\t"), block)
    used = dict(line.strip().partition(" = ")[::2] for line in lines)
    used = {k: v.strip("[]").removeprefix("class ") for k, v in used.items()}
    assert wanted.keys() - used.keys() == {"config.providers.env.class"}
    assert {k: used[k] for k in wanted.keys() & used.keys()}.items() <= wanted.items()
    assert used["offset.flush.interval.ms"] == "3600000"


def test_the_evidence_has_no_password_and_nothing_is_left_in_the_services(evaluated):
    root = Path(evaluated["healthy", "resilient"]["evidence"]).parents[2]
    names = {json.loads(p.read_text())["name"] for p in root.glob("*/capture.json")}
    assert len(names) == len({case.capture for case in CASES.values()})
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


def test_waiting_for_a_capture_that_stopped_kafka_connect_is_not_an_error():
    """It was one: the services were looked at before the lock, and not after it."""
    got_it = threading.Event()

    def wait() -> None:
        with services.exclusive_use():
            got_it.set()

    with services.exclusive_use():
        services.kill_connect()
        other = threading.Thread(target=wait)
        other.start()
        with services.database() as db:
            query = "select 1 from pg_locks where locktype = 'advisory' and not granted"
            services.wait_until("the other one waits", lambda: db.execute(query).fetchone())
        assert not got_it.is_set()
        services.start_connect()
    other.join(120)
    assert got_it.is_set()


def test_a_log_that_lacks_a_change_is_refused(captured):
    truth = captured.changes
    source = {t: rows for t, rows in Judge(captured).truth.items() if t in capturing.KEYS}

    def require(records, source=source) -> None:
        capturing._require_complete(truth, truth, records, source)

    require(captured.records)
    lost = next(r for r in captured.records if r.value is not None)
    with pytest.raises(services.ServicesError, match="1 changes missing"):
        require([r for r in captured.records if r is not lost])
    with pytest.raises(services.ServicesError, match="PostgreSQL disagree"):
        require(captured.records, {**source, "orders": []})
    assert captured.facts["fence"]["saved_position"] >= captured.facts["fence"]["lsn"]


def test_a_reader_takes_turns_and_stops_at_the_end_of_the_log(captured, tmp_path):
    target = captured.directory / "target.json"
    consumer = capturing._reader()
    places = capturing.places(captured.name)
    reader = Reader(consumer, dict.fromkeys(places, 0), target)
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
        lines = [{"attempt": 1, **line} for line in lines]
        return _views(lines, judge, STRATEGIES["checkpoint"], history=True)["wrong"]

    assert wrong(received, {"step": "persisted", "state": after}) == 0
    assert wrong(received, {"step": "persisted", "state": before}) == 1
    # Received, and lost by a crash. The next attempt begins before it, or after it.
    end = {"step": "finished", "state": before}
    assert wrong(received, {"step": "started", "start": []}, end) == 0
    assert wrong(received, {"step": "started", "start": received["next"]}, end) == 1
