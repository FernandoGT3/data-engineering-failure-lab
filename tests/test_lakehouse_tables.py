"""Real Iceberg tables with SQLite as their catalog. No service, but the ``lakehouse`` packages."""

import json
import random
import socket
import subprocess
import sys
import threading
from dataclasses import replace
from datetime import date
from pathlib import Path

import pytest

pytest.importorskip("pyiceberg", reason="needs: uv sync --extra lakehouse")

from sqlalchemy import event

from failure_lab.journal import Journal, read_journal
from failure_lab.lakehouse import catalogs, experiment, observed, scenarios
from failure_lab.lakehouse.catalogs import IDENTIFIER, SCHEMA
from failure_lab.lakehouse.cli import main as cli
from failure_lab.lakehouse.connection import LosesTheReply
from failure_lab.lakehouse.experiment import ExperimentError, run_cells
from failure_lab.lakehouse.inspection import Inspection
from failure_lab.lakehouse.observed import THE_SWAP, ObservedCatalog, Observer
from failure_lab.lakehouse.reference import outcome
from failure_lab.lakehouse.scenarios import (
    CASES,
    METADATA,
    PLANNED,
    STRATEGIES,
    VARIANTS,
    Options,
)
from failure_lab.lakehouse.storm import storm
from failure_lab.lakehouse.workload import Action, Operation
from failure_lab.lakehouse.writer import (
    Marks,
    Rejected,
    Writer,
    make_plan,
    published,
    table_properties,
)

DAY = "2026-01-05"


def place(operation: str, *orders: str) -> Operation:
    return Operation(operation, tuple(Action("place", o, 100, DAY) for o in orders))


def change(operation: str, kind: str, order: str, amount: int = 0) -> Operation:
    return Operation(operation, (Action(kind, order, amount),))


class Lab:
    """A table, and writers in this process, which can do something at a point of the other."""

    def __init__(self, directory: Path, properties: dict[str, str] | None = None) -> None:
        self.directory = directory
        self.journal = directory / "journal.jsonl"
        catalogs.prepare("test", "sqlite", directory, properties or {})

    def catalog(self) -> ObservedCatalog:
        return ObservedCatalog(
            "test",
            **{
                "uri": catalogs.uri("sqlite", self.directory),
                "warehouse": catalogs.warehouse(self.directory),
                "init_catalog_tables": "false",
                "py-io-impl": "failure_lab.lakehouse.observed.ObservedFileIO",
            },
        )

    def load(self):
        return self.catalog().load_table(IDENTIFIER)

    def writer(self, strategy: str, name: str = "writer", catalog=None, at=None) -> Writer:
        """``at`` is a point and what happens there, once."""
        observer = Observer(Journal(self.journal, 1, {"writer": name}))
        if at:
            point, action = at
            reach = observer.reach

            def interrupted(reached: str) -> None:
                nonlocal action
                reach(reached)
                if reached == point and action:
                    now, action = action, None
                    now()
                    observed.watch(observer)

            observer.reach = interrupted
        observed.watch(observer)
        catalog = catalog or self.catalog()
        marks = Marks(self.directory / f"marks-{name}.json")
        load = lambda: catalog.load_table(IDENTIFIER)  # noqa: E731
        return Writer(load, (STRATEGIES | VARIANTS)[strategy], marks, observer)

    def inspect(self) -> Inspection:
        return Inspection(self.load().metadata_location)

    def orders(self) -> list[tuple]:
        found = self.inspect()
        return sorted(found.state(found.current)["orders"])

    def ids(self) -> list[str]:
        return [row[0] for row in self.orders()]


@pytest.fixture
def lab(tmp_path) -> Lab:
    return Lab(tmp_path)


# --- the rules, the reference and the judges ------------------------------------------------------


def test_the_writer_and_the_reference_agree_about_any_work():
    """They have the rules of the business from two places. 400 random histories compare them."""
    for seed in range(400):
        rng = random.Random(seed)
        rows: dict[str, dict] = {}
        operations, effects = [], {}
        for number in range(8):
            actions = []
            for order in rng.sample("abcdef", rng.randint(1, 4)):
                kind = rng.choice(("register", "pay", "cancel", "reprice", "remove"))
                actions.append(Action(kind, order, rng.randint(1, 99), DAY, rng.random() < 0.3))
            operation = Operation(str(number), tuple(actions))
            operations.append(operation)
            plan = make_plan(operation, rows)
            for order in plan.remove:
                del rows[order]
            rows |= {row["order_id"]: row for row in plan.write}
            effects[operation.id] = tuple(plan.effects)
        truth = outcome(operations)
        assert effects == truth.effects
        columns = ("order_id", "status", "amount_cents", "order_date", "version")
        found = sorted(tuple(row[c] for c in columns) for row in rows.values())
        assert found == sorted(truth.state["orders"])


def test_the_writer_does_not_know_what_is_expected():
    code = (
        "import sys, failure_lab.lakehouse.writer;"
        "judges = ('oracle', 'lakehouse.reference', 'lakehouse.inspection',"
        " 'lakehouse.experiment');"
        "sys.exit(' '.join(j for j in judges if f'failure_lab.{j}' in sys.modules) or None)"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr


def test_the_reference_does_not_know_iceberg():
    code = (
        "import sys, failure_lab.lakehouse.reference;"
        "sys.exit(any(m.startswith(('pyiceberg', 'pyarrow', 'sqlalchemy'))"
        " for m in sys.modules))"
    )
    assert subprocess.run([sys.executable, "-c", code], capture_output=True).returncode == 0


# --- files, references, snapshots -----------------------------------------------------------------


def test_a_file_in_the_storage_is_not_a_part_of_the_table(lab):
    lab.writer("operation-id").perform(place("1", "a"))
    before = lab.inspect().look("before")
    data = next((lab.directory / "warehouse").rglob("*.parquet"))
    (data.parent / "00000-0-somebody-else.parquet").write_bytes(data.read_bytes())
    after = lab.inspect().look("after")
    assert after["storage"]["data"]["unreferenced"] == ["00000-0-somebody-else.parquet"]
    assert (after["rows"], after["rows_in_all_files"]) == (1, 2)
    assert after["state"] == before["state"]
    assert after["snapshot"] == before["snapshot"]


def test_an_old_snapshot_keeps_its_files_and_its_state(lab):
    writer = lab.writer("operation-id")
    states = []
    for operation in (place("1", "a", "b"), change("2", "pay", "a"), change("3", "remove", "b")):
        writer.perform(operation)
        found = lab.inspect()
        states.append((found.current, found.state(found.current)))
    final = lab.inspect()
    for snapshot, state in states:
        assert final.state(snapshot) == state
        assert final.readers_agree(snapshot)
    storage = final.storage()
    # The file with a and b is out of date, and still the only one that has the first snapshot.
    assert storage["data"]["history"] > 0
    assert not any(storage[kind]["missing"] or storage[kind]["unreferenced"] for kind in storage)
    history = final.snapshots()
    assert [s["parent"] for s in history] == [None, *(s["id"] for s in history[:-1])]


def test_one_commit_may_have_a_snapshot_that_nobody_ever_saw(lab):
    """Replacing rows is a delete and an append. Both are published by one swap of the catalog.

    PyIceberg writes both into the history of the table, with the time at which each was made. So a
    query for a moment in between gets a state that no reader could see at that moment.
    """
    writer = lab.writer("operation-id")
    writer.perform(place("1", "a", "b"))
    writer.perform(change("2", "pay", "a"))
    found = lab.inspect()
    first, removed, added = found.snapshots()
    assert [s["was_current"] for s in (first, removed, added)] == [True, False, True]
    assert [s["in_history"] for s in (first, removed, added)] == [True, True, True]
    assert [s["rows"] for s in (first, removed, added)] == [2, 1, 2]
    table = found.table
    assert table.snapshot_as_of_timestamp(removed["at_ms"]).snapshot_id in {
        int(removed["id"]),
        int(added["id"]),  # if both were made in the same millisecond
    }


def test_a_missing_file_is_noticed(lab):
    lab.writer("operation-id").perform(place("1", "a"))
    data = next((lab.directory / "warehouse").rglob("*.parquet"))
    data.rename(lab.directory / "elsewhere")
    assert lab.inspect().storage()["data"]["missing"] == [data.name]


# --- the identity of an operation -----------------------------------------------------------------


def test_an_operation_counts_only_if_readers_see_its_snapshot(lab):
    """After a rollback the snapshot is still in the metadata, but its rows are not in the table."""
    writer = lab.writer("operation-id")
    writer.perform(place("1", "a"))
    first = lab.load().current_snapshot().snapshot_id
    writer.perform(place("2", "b"))
    assert published(lab.load(), "2")
    lab.load().manage_snapshots().rollback_to_snapshot(first).commit()
    table = lab.load()
    assert any(
        s.summary.additional_properties.get("failure-lab.operation-id") == "2"
        for s in table.snapshots()
    )
    assert published(table, "2") is None
    writer.perform(place("2", "b"))
    assert lab.ids() == ["a", "b"]


def test_an_operation_is_forgotten_with_its_snapshot(lab):
    """A limit. Who expires snapshots must not expect old operations to be sent again."""
    writer = lab.writer("operation-id")
    writer.perform(place("1", "a"))
    first = lab.load().current_snapshot().snapshot_id
    writer.perform(place("2", "b"))
    lab.load().maintenance.expire_snapshots().by_id(first).commit()
    writer.perform(place("1", "a"))
    assert lab.ids() == ["a", "a", "b"]


# --- conflicts ------------------------------------------------------------------------------------


def test_the_catalog_keeps_two_writers_from_replacing_the_same_version(lab):
    other = lab.writer("operation-id", "other")
    lab.writer("operation-id", at=(METADATA, lambda: other.perform(place("2", "b")))).perform(
        place("1", "a")
    )
    assert lab.ids() == ["a", "b"]
    refused = [x for x in read_journal(lab.journal) if x["step"] == "refused"]
    assert [x["by"] for x in refused] == ["catalog"]
    # What the refused attempt wrote for that is still there.
    assert len(lab.inspect().storage()["metadata"]["unreferenced"]) == 1


def test_without_the_comparison_of_the_catalog_a_confirmed_commit_is_lost(lab):
    """A mutation: the same swap, but it does not ask which version is there."""
    careless = lab.catalog()

    @event.listens_for(careless.engine, "before_cursor_execute", retval=True)
    def forget(_connection, _cursor, statement, parameters, *_):
        if statement.startswith(THE_SWAP):
            assert statement.count("iceberg_tables.metadata_location = ?") == 1
            statement = statement.replace("iceberg_tables.metadata_location = ?", "? != ''")
        return statement, parameters

    other = lab.writer("operation-id", "other")
    lab.writer(
        "operation-id",
        catalog=careless,
        at=(METADATA, lambda: other.perform(place("2", "b"))),
    ).perform(place("1", "a"))
    steps = [x["step"] for x in read_journal(lab.journal)]
    assert steps.count("done") == steps.count("confirmed") == 2  # both were told that it is fine
    assert lab.ids() == ["a"]


def test_repetitions_by_the_library_do_not_ask_whether_the_operation_is_done(lab):
    """What ``conditional`` is for. The property of the table is a part of it, not a preference."""

    def race(where: Lab) -> list[str]:
        operation = place("1", "a")
        other = where.writer("operation-id", "other")
        where.writer("conditional", at=(METADATA, lambda: other.perform(operation))).perform(
            operation
        )
        return where.ids()

    assert race(lab) == ["a", "a"]
    careful = lab.directory / "careful"
    careful.mkdir()
    assert race(Lab(careful, table_properties(STRATEGIES["conditional"]))) == ["a"]


def test_a_premise_that_is_no_longer_true(lab):
    """The library sees that the file has changed. What that means for a payment, it cannot know."""
    lab.writer("operation-id", "setup").perform(place("0", "a"))
    cancel, pay = change("1", "cancel", "a"), change("2", "pay", "a")
    other = lab.writer("operation-id", "other")
    with pytest.raises(Rejected):
        lab.writer("operation-id", at=(PLANNED, lambda: other.perform(cancel))).perform(pay)
    assert [row[1] for row in lab.orders()] == ["cancelled"]
    # Sent again as it was, the payment wins over a cancellation that somebody was told about.
    lab.writer("resubmit", "second").perform(place("3", "b"))
    cancel, pay = change("4", "cancel", "b"), change("5", "pay", "b")
    lab.writer("resubmit", "third", at=(PLANNED, lambda: other.perform(cancel))).perform(pay)
    assert [row[1] for row in lab.orders()] == ["cancelled", "paid"]


# --- experiments with processes -------------------------------------------------------------------

SOME = [
    ("healthy", "conditional"),
    ("crash-data-written", "inspect-files"),
    ("crash-swapping", "operation-id"),
    ("crash-committed-change", "inspect-table"),
    ("crash-committed-change", "split-commit"),
    ("same-orders", "resubmit"),
    ("zombie-writer", "operation-id"),
    ("zombie-writer", "conditional"),
]


@pytest.mark.parametrize("cell", SOME, ids="--".join)
def test_a_few_experiments_end_as_documented(cell, tmp_path, capsys):
    [result] = run_cells([cell], Options(seed=3, orders=9), "sqlite", tmp_path)
    assert result["problems"] == []
    assert result["outcome"] == CASES[cell[0]].documented(cell[1])
    assert result["hypothesis"]["as_documented"]
    # What a page could show later says nothing about the machine. The tables do.
    evidence = Path(result["evidence"])
    assert str(tmp_path) not in (evidence / "result.json").read_text()
    if cell[0] == "healthy":
        run = result["evidence"]
        assert cli(["snapshots", run]) == 0
        assert capsys.readouterr().out.count("| never |") == 2
        assert cli(["snapshots", run, "--at", result["snapshots"][0]["id"]]) == 0
        assert len(capsys.readouterr().out.splitlines()) == 9
        with pytest.raises(SystemExit):
            cli(["snapshots", run, "--at", "1"])


def test_a_fault_that_does_not_happen_is_not_an_experiment(tmp_path, monkeypatch):
    """A strategy must not pass because nobody interrupted it."""
    never = replace(CASES["crash-committed"], point="nowhere")
    monkeypatch.setitem(scenarios.CASES, "crash-committed", never)
    monkeypatch.setitem(experiment.LEFT_BEHIND, "nowhere", set())
    [result] = run_cells([("crash-committed", "operation-id")], Options(), "sqlite", tmp_path)
    assert "the writer ended with 0, not by SIGKILL" in result["problems"]
    assert result["outcome"] == "right"
    assert not result["hypothesis"]["held"]
    assert not result["hypothesis"]["as_documented"]


def test_a_fault_at_another_point_is_noticed_in_the_storage(tmp_path, monkeypatch):
    """The journal alone would not do: here it says what the case expects."""
    monkeypatch.setitem(experiment.LEFT_BEHIND, scenarios.DATA, {"data", "manifest"})
    cell = ("crash-data-written", "operation-id")
    [result] = run_cells([cell], Options(), "sqlite", tmp_path)
    assert result["problems"] == ["data-written, but these files are left: ['data']"]


def test_a_writer_that_cannot_work_is_an_error_and_not_a_result(tmp_path, monkeypatch):
    """``conditional`` is only right if the library does not repeat commits, so it insists."""
    monkeypatch.setattr(experiment, "table_properties", lambda _: {})
    with pytest.raises(ExperimentError, match="ended before it was stopped"):
        run_cells([("zombie-writer", "conditional")], Options(), "sqlite", tmp_path)


def test_writers_that_race_lose_nothing(tmp_path):
    result = storm("conditional", "sqlite", writers=3, operations=4, root=tmp_path)
    assert result["done"] == 12
    assert result["failed"] == result["rejected"] == 0
    assert result["lost"] == result["twice"] == result["problems"] == []


# --- the connection that breaks -------------------------------------------------------------------


def test_the_connection_breaks_between_the_commit_and_the_answer():
    asked = []
    server = socket.create_server(("127.0.0.1", 0))

    def catalog() -> None:
        connection, _ = server.accept()
        while question := connection.recv(1024):
            asked.append(question)
            connection.sendall(b"COMMIT\0" if b"COMMIT" in question else b"yes")

    threading.Thread(target=catalog, daemon=True).start()
    proxy = LosesTheReply(server.getsockname()[1])
    with socket.create_connection(("127.0.0.1", proxy.port), timeout=10) as writer:
        writer.sendall(b"COMMIT 1")
        assert writer.recv(1024) == b"COMMIT\0"  # not armed yet
        proxy.arm()
        writer.sendall(b"UPDATE")
        assert writer.recv(1024) == b"yes"
        writer.sendall(b"COMMIT 2")
        assert writer.recv(1024) == b""
    assert proxy.confirmed
    assert asked == [b"COMMIT 1", b"UPDATE", b"COMMIT 2"]
    proxy.close()
    server.close()


# --- the command line -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    "arguments",
    [
        ["compare", "interrupted-commit", "--case", "reply-lost", "--catalog", "sqlite"],
        ["compare", "interrupted-commit", "--case", "zombie-writer", "--catalog", "sqlite"],
        ["compare", "healthy", "--orders", "2"],
        ["snapshots", "nowhere"],
    ],
)
def test_invalid_usage(arguments):
    with pytest.raises(SystemExit) as error:
        cli(arguments)
    assert error.value.code == 2


def test_a_report_shows_what_was_run_with_this_laboratory_alone(tmp_path, monkeypatch, capsys):
    """The first steps in the release notes. In 0.3.0 they ended with "0 runs"."""
    from failure_lab.cli import main

    monkeypatch.setattr(catalogs, "STATE_DIR", tmp_path / "lakehouse")
    steps = ["lakehouse", "compare", "interrupted-commit", "--catalog", "sqlite"]
    assert main([*steps, "--case", "crash-committed"]) == 0
    ran = len(list((tmp_path / "lakehouse").glob("*/*/result.json")))
    capsys.readouterr()
    nothing = ["--artifacts-dir", str(tmp_path / "none"), "--streaming-dir", str(tmp_path / "none")]
    where = ["--lakehouse-dir", str(tmp_path / "lakehouse"), "--output", str(tmp_path / "site")]
    assert main(["report", *nothing, *where]) == 0
    assert ran and f"lakehouse  {ran} runs with a result" in capsys.readouterr().out
    shown = json.loads((tmp_path / "site" / "data" / "lakehouse.json").read_text())
    assert next(p["recorded"] for p in shown["populations"] if p["id"] == "matrix") == ran


def test_without_postgresql_the_lab_says_what_to_do(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(catalogs, "PASSWORD_FILE", tmp_path / "password")
    monkeypatch.setattr(catalogs, "STATE_DIR", tmp_path)
    with socket.create_server(("127.0.0.1", 0)) as unused:
        port = unused.getsockname()[1]
    monkeypatch.setattr(
        catalogs, "uri", lambda *_: f"postgresql+psycopg://lab:x@127.0.0.1:{port}/lab"
    )
    assert cli(["compare", "healthy"]) == 1
    message = capsys.readouterr().err
    assert "failure-lab lakehouse up" in message
    assert "--catalog sqlite" in message


def test_the_schema_is_the_one_that_the_reference_describes():
    assert SCHEMA.column_names == ["order_id", "status", "amount_cents", "order_date", "version"]
    row = outcome([place("1", "a")]).state["orders"][0]
    assert row == ("a", "open", 100, date(2026, 1, 5), 1)
    assert json.loads(json.dumps(place("1", "a").as_dict()))  # what a writer is given is plain
