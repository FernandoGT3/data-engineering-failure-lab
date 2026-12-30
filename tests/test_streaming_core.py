"""The parts of the streaming lab that need neither Docker nor the ``streaming`` extra.

``fixtures/cdc_log.jsonl`` is a real log. Debezium wrote it while Kafka Connect was killed in the
middle, so part of it is there twice. These tests decide what a sink does with those records. They
do not show how Kafka or Debezium behave; ``test_streaming_live.py`` does.
"""

import json
import re
import subprocess
import sys
from collections import Counter
from dataclasses import asdict, replace
from datetime import date
from itertools import pairwise
from pathlib import Path

import pytest
import yaml

from failure_lab.cli import main
from failure_lab.demo import build_demo
from failure_lab.paths import FIXTURES_DIR, REPO_ROOT
from failure_lab.provenance import provenance
from failure_lab.streaming.evidence import collect, undocumented
from failure_lab.streaming.identities import fault_missing, repetitions, study
from failure_lab.streaming.records import Record, change_identity, decode
from failure_lab.streaming.reference import expected_state
from failure_lab.streaming.scenarios import (
    CASES,
    CELLS,
    RECORDS,
    STRATEGIES,
    Options,
    start_positions,
)
from failure_lab.streaming.sink import Sink
from failure_lab.streaming.tables import KEYS, RELATIONS, digest
from failure_lab.streaming.workload import UPDATES, Change, plan_transactions
from failure_lab.validation import compare_states

SEED, ORDERS = 147, 6  # of the recorded log


@pytest.fixture(scope="module")
def log() -> list[Record]:
    lines = (FIXTURES_DIR / "cdc_log.jsonl").read_text().splitlines()
    return [Record(**json.loads(line)) for line in lines]


@pytest.fixture(scope="module")
def once(log) -> list[Record]:
    """The same log without the copies."""
    seen = set()
    return [
        r
        for r in log
        if r.value is None or not (change_identity(r) in seen or seen.add(change_identity(r)))
    ]


@pytest.fixture(scope="module")
def truth() -> dict:
    planned = plan_transactions(SEED, ORDERS)
    return expected_state(change for transaction in planned for change in transaction.changes)


@pytest.fixture
def written(tmp_path):
    """The state after writing groups of records, one transaction each."""

    def write(strategy: str, *groups: list[Record]) -> dict:
        sink = Sink(tmp_path / "sink.duckdb", STRATEGIES[strategy])
        for group in groups:
            sink.begin()
            sink.write(group)
            sink.commit()
        state = sink.state()
        sink.close()
        return state

    return write


def in_groups(records: list[Record], size: int = 7) -> list[list[Record]]:
    return [records[n : n + size] for n in range(0, len(records), size)]


@pytest.mark.parametrize("seed", [1, 7, 42, 99])
def test_the_workload_is_reproducible_and_says_which_change_is_which(seed):
    planned = plan_transactions(seed, 20)
    assert planned == plan_transactions(seed, 20)
    changes = [change for transaction in planned for change in transaction.changes]
    assert len({change.identity for change in changes}) == len(changes)
    kinds = {transaction.kind for transaction in planned}
    assert kinds >= {*UPDATES, "place", "paid", "cancelled", "repeated", "erase"}


@pytest.mark.parametrize("seed", [1, 7, 42, 99])
def test_overlapping_transactions_never_wait_for_each_other(seed):
    planned = plan_transactions(seed, 20)
    pairs = [(a, b) for a, b in pairwise(planned) if a.commits_after_next]
    assert pairs
    for first, second in pairs:
        assert not second.commits_after_next
        entities = [{change.row["order_id"] for change in t.changes} for t in (first, second)]
        assert entities[0].isdisjoint(entities[1])


def test_the_reference_agrees_with_an_example_worked_out_by_hand():
    def order(status, amount, version, order_id="a"):
        return {
            "order_id": order_id,
            "status": status,
            "amount_cents": amount,
            "order_date": date(2025, 1, 2),
            "version": version,
        }

    item = {"order_id": "a", "line": 1, "sku": "x", "quantity": 2, "unit_price_cents": 50}
    placed, paid = order("placed", 100, 1), order("paid", 100, 2)
    other = order("paid", 70, 1, "b")
    state = expected_state(
        [
            Change("orders", "c", None, placed),
            Change("order_items", "c", None, {**item, "version": 1}),
            Change("orders", "u", placed, paid),
            Change("orders", "c", None, other),
            Change("orders", "d", other, None),
        ]
    )
    assert state == {
        "orders": [("a", "paid", 100, date(2025, 1, 2), 2)],
        "order_items": [("a", 1, "x", 2, 50, 1)],
        "order_changes": [
            ("a", 1, "c", "placed", 100),
            ("a", 2, "u", "paid", 100),
            ("b", 1, "c", "paid", 70),
            ("b", 1, "d", "paid", 70),
        ],
        "daily_revenue": [(date(2025, 1, 2), 1, 100)],
    }


def test_the_digest_sees_repeated_rows_but_not_their_order(truth):
    assert digest({name: rows[::-1] for name, rows in truth.items()}) == digest(truth)
    twice = {**truth, "order_changes": [*truth["order_changes"], truth["order_changes"][0]]}
    assert digest(twice) != digest(truth)


def test_a_tombstone_is_a_record_although_its_message_is_falsy():
    class Tombstone:  # like a message of confluent-kafka, whose length is that of its value
        __len__ = lambda self: 0  # noqa: E731
        topic = lambda self: "lab.public.orders"  # noqa: E731
        partition = lambda self: 1  # noqa: E731
        offset = lambda self: 5  # noqa: E731
        key = lambda self: b'{"order_id": "a"}'  # noqa: E731
        value = lambda self: None  # noqa: E731

    assert not Tombstone()
    assert decode(Tombstone()) == Record("lab.public.orders", 1, 5, {"order_id": "a"}, None)


@pytest.mark.parametrize("strategy", RECORDS)
def test_every_strategy_is_right_when_each_change_arrives_once(strategy, once, truth, written):
    assert compare_states(truth, written(strategy, *in_groups(once)), RELATIONS) == []


@pytest.mark.parametrize("strategy", RECORDS)
def test_only_the_source_identity_recognizes_a_change_at_a_new_offset(
    strategy, log, truth, written
):
    divergences = compare_states(truth, written(strategy, *in_groups(log)), RELATIONS)
    assert (not divergences) == (strategy in CASES["reemission"].correct)
    # The state by key is right even so. What accumulates is not.
    assert {d.relation for d in divergences} <= {"order_changes", "daily_revenue"}


@pytest.mark.parametrize("size", [1, 7, 1000])
def test_the_resilient_result_does_not_depend_on_the_size_of_the_groups(size, log, truth, written):
    assert digest(written("resilient", *in_groups(log, size))) == digest(truth)


@pytest.mark.parametrize("strategy", RECORDS)
def test_records_that_are_read_again(strategy, once, truth, written):
    """The same records, at the same offsets, after everything was written."""
    state = written(strategy, *in_groups(once), *in_groups(once[len(once) // 2 :]))
    assert (digest(state) == digest(truth)) == (strategy in CASES["rewind"].correct)


@pytest.mark.parametrize("strategy", ["checkpoint", "resilient"])
def test_effects_and_position_are_lost_or_kept_together(strategy, once, tmp_path):
    path, groups = tmp_path / "sink.duckdb", in_groups(once)
    sink = Sink(path, STRATEGIES[strategy])
    sink.begin()
    sink.write(groups[0])
    sink.commit()
    state, positions = sink.state(), sink.positions()
    assert positions
    sink.begin()
    sink.write(groups[1])
    assert sink.positions() != positions
    sink.close()  # without a commit
    sink = Sink(path, STRATEGIES[strategy])
    assert (sink.state(), sink.positions()) == (state, positions)
    sink.close()


def test_a_consumer_never_begins_after_what_its_sink_has():
    place, new = ("t", 0), ("t", 1)
    for stored, confirmed, start in ((5, 9, 5), (9, 5, 5), (9, 9, 9)):
        found = start_positions(
            STRATEGIES["resilient"], [place, new], {place: confirmed}, {place: stored}
        )
        assert found == {place: start, new: 0}
    # Without a position of its own, a strategy can only believe Kafka.
    assert start_positions(STRATEGIES["persist-first"], [place], {place: 9}, {}) == {place: 9}
    # Offsets of a group expire. The sink still knows.
    assert start_positions(STRATEGIES["resilient"], [place], {}, {place: 7}) == {place: 7}


def test_which_identifiers_tell_a_copy_from_a_new_change(log):
    found = study(log)
    assert found["repeated_records"] == 24
    right = {
        name
        for name, mistakes in found["candidates"].items()
        if mistakes == {"hidden": 0, **{"repeated": 0}}
    }
    # This log is from before Debezium was asked for transactions, so it has no positions in them.
    assert right - {"txId, table, position"} == {"topic, key, LSN", "highest LSN per topic and key"}
    assert found["candidates"]["topic, partition, offset"] == {"hidden": 0, "repeated": 24}
    facts = found["observed"]
    assert facts["changes_sharing_an_lsn"] > 0
    assert facts["lsn_goes_back_within_a_partition"] > 0
    assert facts["copies_in_another_partition"] == 0
    assert facts["fields_that_differ_between_copies"] == {"ts_ms": 24}


def test_the_checks_notice_repetition_but_not_every_loss(once, tmp_path):
    def checks(name: str, records: list[Record]) -> dict:
        sink = Sink(tmp_path / name, STRATEGIES["persist-first"])
        sink.begin()
        sink.write(records)
        sink.commit()
        found = sink.failed_checks()
        sink.close()
        return found

    assert checks("right", once) == {}
    of_orders = [r for r in once if r.table == "orders" and r.value]
    updates = Counter(r.key["order_id"] for r in of_orders if r.value["op"] == "u")
    order_id = next(name for name, count in updates.items() if count > 1)
    history = [r for r in of_orders if r.key["order_id"] == order_id and r.value["op"] == "u"]
    assert "a change of an order was written more than once" in checks("copy", [*once, history[0]])
    lost = [r for r in once if r is not history[0]]
    assert "a change of an order is missing" in checks("gap", lost)
    # Nothing in the sink says that there should be one more. This is a limit, not a feature.
    repeated = next(
        r
        for r in of_orders
        if r.value["op"] == "u"
        and r.value["before"]["status"] == r.value["after"]["status"] == "paid"
    )
    last = [r for r in of_orders if r.key == repeated.key and r.value["op"] != "d"][-1]
    assert last is repeated
    assert checks("tail", [r for r in once if r is not last]) == {}


def test_the_batch_lab_does_not_load_the_streaming_lab():
    code = (
        "import sys; from failure_lab.cli import main; main(['list']);"
        "sys.exit(any(m.startswith(('failure_lab.streaming', 'confluent_kafka', 'psycopg'))"
        " for m in sys.modules))"
    )
    assert subprocess.run([sys.executable, "-c", code], capture_output=True).returncode == 0


def test_sinks_and_evidence_need_no_client_of_the_services():
    """Where both are installed, nothing else notices an import too many."""
    code = (
        "import sys; sys.modules['psycopg'] = sys.modules['confluent_kafka'] = None;"
        "from failure_lab.streaming import detection, evidence, identities, retention, transactions"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr


@pytest.mark.parametrize("process", ["pipeline", "streaming.transactions", "streaming.consumer"])
def test_what_moves_the_data_does_not_know_what_is_expected(process):
    """Neither batch nor streaming could look the answer up, to publish or to recover."""
    if process.endswith("consumer"):
        pytest.importorskip("confluent_kafka")
    code = (
        f"import sys, failure_lab.{process};"
        "judges = {'oracle', 'observation', 'evaluation', 'runner', 'report',"
        " 'streaming.reference', 'streaming.workload', 'streaming.experiment',"
        " 'streaming.capture'};"
        "sys.exit(' '.join(j for j in judges if f'failure_lab.{j}' in sys.modules) or None)"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr


def recorded(name: str) -> list[Record]:
    lines = (FIXTURES_DIR / "cdc" / f"{name}.jsonl").read_text().splitlines()
    return [r for r in (Record(**json.loads(line)) for line in lines) if r.table in KEYS]


def test_a_log_without_the_injected_fault_is_not_judged():
    """The first trial of F10 sent 63 updates again and no delete, so it could refute nothing."""
    steady = repetitions(recorded("steady"))
    assert steady == {"copies": {}, "snapshots": 0}
    assert fault_missing("steady", steady) is None
    assert fault_missing("reemitted", steady) == "nothing was sent again"
    assert fault_missing("snapshot-interrupted", steady) == "there is no second snapshot"

    lifecycle = repetitions(recorded("lifecycle-reemitted"))
    assert lifecycle["copies"]["d"] and fault_missing("lifecycle-reemitted", lifecycle) is None
    only_updates = {"copies": {"u": 63}, "snapshots": 0}
    assert fault_missing("lifecycle-reemitted", only_updates) == "no delete was sent again"
    assert fault_missing("reemitted", only_updates) is None

    for kind in ("snapshot-interrupted", "snapshot-repeated"):
        assert fault_missing(kind, repetitions(recorded(kind))) is None
        assert fault_missing(kind, {"copies": {}, "snapshots": 1})


def test_without_the_extra_the_command_says_what_to_install(monkeypatch, capsys):
    for name in [m for m in sys.modules if m.startswith("failure_lab.streaming.")]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "psycopg", None)
    monkeypatch.setitem(sys.modules, "confluent_kafka", None)
    assert main(["streaming", "status"]) == 2
    assert "uv sync --extra streaming" in capsys.readouterr().err


PINNED = re.compile(r":[\w.-]+@sha256:[0-9a-f]{64}$")
CONNECT_FILE = REPO_ROOT / "infra" / "streaming" / "connect.Dockerfile"


def test_everything_in_the_image_of_kafka_connect_is_fixed_by_a_hash():
    """Its name is a hash of this file. That says what ran only if the file leaves nothing open."""
    text = CONNECT_FILE.read_text()
    text, settings = re.sub(r"<<'EOF'.*?\nEOF\n", "SETTINGS\n", text, flags=re.DOTALL), text
    steps = [line.split() for line in text.replace("\\\n", " ").splitlines() if line[:1].isalpha()]
    bases = {step[1] for step in steps if step[0] == "FROM"}
    broker = yaml.safe_load((CONNECT_FILE.parent / "compose.yaml").read_text())["services"]["kafka"]
    assert bases == {broker["image"]} and PINNED.search(broker["image"])
    for name, *arguments in steps:
        if name == "ADD":
            assert re.fullmatch(r"--checksum=sha256:[0-9a-f]{64}", arguments[0])
            assert arguments[1].startswith("https://repo1.maven.org/maven2/")
        if name == "COPY":  # nothing from the machine that builds it
            assert arguments[0] == "--from=connector" or arguments[0] == "SETTINGS"
        assert name not in ("ARG", "ENV", "SECRET")
    (run,) = [step for step in steps if step[0] == "RUN"]
    assert not {"apk", "curl", "wget", "sh", "bash"} & set(run)
    assert "password" not in settings.lower().replace("refer to the password by name", "")


def test_the_image_of_kafka_connect_is_named_after_what_it_is_made_from(monkeypatch, tmp_path):
    services = pytest.importorskip("failure_lab.streaming.services")
    before = services.connect_image()
    assert re.fullmatch(r"failure-lab-connect:[0-9a-f]{16}", before)
    changed = tmp_path / "connect.Dockerfile"
    changed.write_text(CONNECT_FILE.read_text().replace("=3600000", "=60000"))
    monkeypatch.setattr(services, "CONNECT_FILE", changed)
    assert services.connect_image() != before


@pytest.mark.parametrize("known", [True, False])
def test_the_image_of_kafka_connect_is_built_from_that_file_alone(monkeypatch, known):
    services = pytest.importorskip("failure_lab.streaming.services")
    commands = []

    def run(command, **options):
        commands.append(command)
        if command[1] == "build":
            assert options["input"] == CONNECT_FILE.read_bytes()
        found = known or command[1] == "build"
        return subprocess.CompletedProcess(command, 0 if found else 1)

    monkeypatch.setattr(services.subprocess, "run", run)
    services._build_connect()
    assert [command[1] for command in commands] == (["image"] if known else ["image", "build"])
    if not known:
        assert commands[1][-1] == "-"  # no directory, only standard input
        assert services.connect_image() in commands[1]


def test_the_services_are_pinned_private_and_isolated():
    text = Path(REPO_ROOT / "infra" / "streaming" / "compose.yaml").read_text()
    compose = yaml.safe_load(text)
    assert compose["name"] == "failure-lab-streaming"
    made_here = compose["services"]["connect"]
    assert made_here["image"].startswith("${STREAMING_CONNECT_IMAGE:?")  # no image by default
    assert made_here["pull_policy"] == "never"
    for service in compose["services"].values():
        assert service is made_here or PINNED.search(service["image"])
        assert all(port.startswith("127.0.0.1:") for port in service["ports"])
        assert service["mem_limit"] and service["healthcheck"]
        assert not {"container_name", "volumes", "network_mode", "privileged"} & service.keys()
    assert "STREAMING_PASSWORD:-" not in text  # no password by default


def test_a_change_at_the_very_position_of_a_snapshot_is_not_a_contradiction(tmp_path):
    """Real records. Found when Kafka Connect began to start faster: until then, something else had
    always been written to the log between the snapshot and the next change."""
    records = recorded("snapshot-boundary")
    row = next(r for r in reversed(records) if r.value["op"] == "r")
    change = next(r for r in records if r.value["op"] == "u" and r.lsn == row.lsn)
    assert row.offset < change.offset and row.value["after"] != change.value["after"]

    sink = Sink(tmp_path / "sink.duckdb", STRATEGIES["resilient"])
    sink.begin()
    sink.write(records)
    sink.commit()
    (item,) = sink.state()["order_items"]
    assert (
        item[RELATIONS["order_items"].columns.index("version")] == change.value["after"]["version"]
    )
    assert sink.unproven() == {}
    # The same position does contradict itself if two changes, or two rows, claim it.
    for claimed in (change, row):
        after = claimed.value["after"] | {"quantity": 99}
        sink.begin()
        sink.write([replace(claimed, offset=1000, value=claimed.value | {"after": after})])
        sink.commit()
        assert sink.unproven()["conflicts"]
    sink.close()


@pytest.mark.parametrize("breaks", ["pull", "build"])
@pytest.mark.parametrize(("broken", "tries", "ups"), [(2, 3, 1), (3, 3, 0)])
def test_only_getting_the_images_is_tried_again(monkeypatch, breaks, broken, tries, ups):
    services = pytest.importorskip("failure_lab.streaming.services")
    calls = []

    def does(command):
        calls.append(command)
        if command == breaks and calls.count(breaks) <= broken:
            raise services.ServicesError("the registry does not answer")

    def compose(command, *arguments, **options):
        does(command)
        if command == "pull":  # a registry is never asked for the image that is made here
            assert set(arguments[-2:]) == {"postgres", "kafka"}
        if command == "up":
            raise services.ServicesError("unhealthy")
        return ""

    monkeypatch.setattr(services, "compose", compose)
    monkeypatch.setattr(services, "_build_connect", lambda: does("build"))
    monkeypatch.setattr(services.time, "sleep", lambda seconds: None)
    with pytest.raises(services.ServicesError, match="unhealthy" if ups else "registry"):
        services.up()
    assert (calls.count(breaks), calls.count("up")) == (tries, ups)


def test_only_a_whole_and_documented_matrix_is_published(tmp_path):
    """Neither what else somebody ran, nor a matrix with holes."""
    recorded_runs = FIXTURES_DIR / "streaming-evidence"
    everything, _ = collect(recorded_runs)
    public, details = collect(recorded_runs, matrix_only=True)
    assert len(everything["runs"]) > len(public["runs"]) == len(details) == 1
    assert public["runs"][0]["options"] == asdict(Options())
    missing = undocumented(public)
    assert len(missing) == len(CELLS) - 1 and all(m.endswith("not run") for m in missing)

    runs = [
        {"case": case, "strategy": strategy, "options": asdict(Options()), "hypothesis": known}
        for case, strategy in CELLS
        for known in ({"held": True, "as_documented": True},)
    ]
    assert undocumented({"runs": runs}) == []
    runs[0] |= {"hypothesis": {"held": False, "as_documented": False}}
    assert undocumented({"runs": runs}) == [f"{CELLS[0][0]}, {CELLS[0][1]}: not as documented"]

    with pytest.raises(ValueError, match="cannot be shown"):
        build_demo(tmp_path / "artifacts", tmp_path / "site", 1, recorded_runs)
    assert not list(tmp_path.iterdir())  # refused before anything ran


def test_evidence_names_its_code_and_no_machine(monkeypatch):
    for name in ("GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_RUN_ID"):
        monkeypatch.delenv(name, raising=False)
    assert provenance()["workflow_run"] is None
    monkeypatch.setenv("GITHUB_SERVER_URL", "https://github.com")
    monkeypatch.setenv("GITHUB_REPOSITORY", "somebody/lab")
    monkeypatch.setenv("GITHUB_RUN_ID", "12")
    assert provenance()["workflow_run"] == "https://github.com/somebody/lab/actions/runs/12"
    monkeypatch.setenv("GITHUB_RUN_ID", "12?token=x")
    assert provenance()["workflow_run"] is None
    assert set(provenance()) == {"version", "commit", "modified", "workflow_run"}
