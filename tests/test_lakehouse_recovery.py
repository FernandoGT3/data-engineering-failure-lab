"""Going back, forgetting and cleaning up, on real tables with SQLite as their catalog.

The experiments show what happens to whole strategies. These tests take single mechanisms apart, and
remove one safeguard at a time to see that it was needed.
"""

import json
import subprocess
import sys
from datetime import date
from pathlib import Path

import pytest

pytest.importorskip("pyiceberg", reason="needs: uv sync --extra lakehouse")

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.table import TableProperties

from failure_lab.journal import Journal, read_journal
from failure_lab.lakehouse import catalogs, maintenance, observed, recovery
from failure_lab.lakehouse.catalogs import SCHEMA
from failure_lab.lakehouse.maintenance import (
    Cleaner,
    Deferred,
    NotDisposable,
    make_disposable,
    references,
    remove,
    stored,
)
from failure_lab.lakehouse.memory import (
    AGAIN,
    DONE,
    DROPPED,
    KEPT,
    Undecided,
    carried,
    entries,
    recall,
)
from failure_lab.lakehouse.observed import Observer
from failure_lab.lakehouse.registry import Registry
from failure_lab.lakehouse.scenarios import DATA, METADATA, PLANNED
from test_lakehouse_tables import Lab, change, place

NO_RETRY = {TableProperties.COMMIT_NUM_RETRIES: "0"}
A, B, C = place("op-1", "a"), place("op-2", "b"), place("op-3", "c")


@pytest.fixture
def lab(tmp_path) -> Lab:
    return Lab(tmp_path, NO_RETRY)


def do(lab: Lab, memory: str, *operations) -> int:
    writer = lab.writer(memory)
    for operation in operations:
        writer.perform(operation)
    return lab.load().metadata.current_snapshot_id


# --- F17: going back ------------------------------------------------------------------------------


def test_a_rollback_can_publish_a_state_that_nobody_meant_and_nobody_ever_saw(lab):
    """The documentation of PyIceberg speaks of snapshots that used to be current. It checks less"""
    do(lab, "lineage", A, change("op-2", "reprice", "a", 5))
    first, half, _ = lab.inspect().snapshots()
    assert [first["was_current"], half["was_current"]] == [True, False]
    recovery.plain_rollback(lab.load(), int(half["id"]))
    assert lab.ids() == []  # the old row is removed, and the new one is not there yet


@pytest.mark.parametrize("version", ["1", "2"])
def test_what_refuses_an_old_attempt_after_a_rollback_is_the_number_of_its_snapshot(
    tmp_path, version
):
    """The refuted hypothesis of ``hung-writer``. Format 1 has no such numbers, and there it holds.

    The attempt has planned on top of A. B is published, and taken back. The current snapshot is
    again the one that the attempt knows, so nothing else can tell it that something has happened.
    """
    lab = Lab(tmp_path, {**NO_RETRY, TableProperties.FORMAT_VERSION: version})
    good = do(lab, "lineage", A)

    def published_and_taken_back() -> None:
        do(lab, "lineage", B)
        recovery.plain_rollback(lab.load(), good)

    late = lab.writer("lineage", "late", at=(PLANNED, published_and_taken_back))
    if version == "1":
        late.perform(B)
        assert lab.ids() == ["a", "b"]  # withdrawn, and there again
    else:
        with pytest.raises(ValueError, match="older than last sequence number"):
            late.perform(B)
        assert lab.ids() == ["a"]


def test_a_rollback_that_was_overtaken_is_refused_and_not_repeated(tmp_path):
    lab = Lab(tmp_path)  # with the repetitions of the library, which help an append
    good = do(lab, "lineage", A)
    do(lab, "lineage", B)
    table = lab.load()
    do(lab, "lineage", C)
    with pytest.raises(CommitFailedException):
        recovery.plain_rollback(table, good)
    assert lab.ids() == ["a", "b", "c"]


def test_a_rollback_needs_a_decision_about_each_operation_that_it_takes_back(lab):
    good = do(lab, "decided", A)
    do(lab, "decided", B, C)
    before = lab.load().metadata_location
    with pytest.raises(recovery.DecisionMissing, match="op-3"):
        recovery.rollback(lab.load(), good, {"op-2": DROPPED})
    with pytest.raises(ValueError, match="not a decision"):
        recovery.rollback(lab.load(), good, {"op-2": DROPPED, "op-3": "perhaps"})
    assert lab.load().metadata_location == before

    recovery.rollback(lab.load(), good, {"op-2": DROPPED, "op-3": AGAIN})
    assert lab.ids() == ["a"]
    # One version of the table has all of it. Nobody can see the one without the other.
    assert lab.load().metadata.metadata_log[-1].metadata_file == before
    do(lab, "decided", A, B, C)
    do(lab, "decided", A, B, C)
    assert lab.ids() == ["a", "c"]
    states = {
        operation: entry["state"] for operation, entry in entries(lab.load().metadata).items()
    }
    assert states == {"op-1": DONE, "op-2": DROPPED, "op-3": DONE}


def test_the_mark_of_a_rollback_makes_an_old_attempt_look_again(lab):
    """Without the mark it ends with an error, see above. With it, it reads what was decided."""
    good = do(lab, "decided", A)

    def published_and_withdrawn() -> None:
        do(lab, "decided", B)
        recovery.rollback(lab.load(), good, {"op-2": DROPPED})

    lab.writer("decided", "late", at=(PLANNED, published_and_withdrawn)).perform(B)
    assert lab.ids() == ["a"]
    assert read_journal(lab.journal)[-1]["how"] == "not repeated, as decided"


def test_without_a_decision_the_writer_says_so_and_changes_nothing(lab):
    good = do(lab, "decided", A)
    do(lab, "decided", B)
    recovery.plain_rollback(lab.load(), good)
    before = lab.load().metadata_location
    with pytest.raises(Undecided, match="nobody has decided"):
        do(lab, "decided", B)
    assert lab.load().metadata_location == before


def test_a_reader_keeps_its_snapshot_whatever_the_table_goes_back_to(lab):
    good = do(lab, "lineage", A)
    do(lab, "lineage", B)
    long_query = lab.load().scan()
    recovery.plain_rollback(lab.load(), good)
    assert sorted(long_query.to_arrow()["order_id"].to_pylist()) == ["a", "b"]
    assert lab.ids() == ["a"]


def test_those_who_recover_do_not_know_what_is_expected():
    code = (
        "import sys\n"
        "from failure_lab.lakehouse import follower, maintenance, memory, past, recovery\n"
        "known = {'reference', 'precedence', 'history_experiment', 'cleaning_experiment'}\n"
        "print(sorted(m for m in sys.modules if m.rpartition('.')[2] in known))"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


# --- F19: forgetting ------------------------------------------------------------------------------


def test_a_tag_keeps_the_snapshot_of_an_operation_but_not_the_way_to_it(lab):
    tagged = do(lab, "lineage", A)
    between = do(lab, "lineage", B)
    do(lab, "lineage", C)
    lab.load().manage_snapshots().create_tag(tagged, "keep").commit()
    recovery.plain_expiry(lab.load(), [between])
    table = lab.load()
    assert table.metadata.snapshot_by_id(tagged)
    assert recall("lineage", table, "op-1") is None  # it would be done again
    assert recall("any-snapshot", table, "op-1")


def test_a_mark_in_the_snapshots_is_lost_if_anybody_else_adds_one(lab):
    """What a second run of the maintenance showed: the fence was the only snapshot left."""
    do(lab, "carried", A)
    table = lab.load()
    foreign = SCHEMA.as_arrow().empty_table()
    table.append(foreign, snapshot_properties=carried(table.metadata))
    recovery.plain_expiry(lab.load(), recovery.all_but_current(lab.load()))
    assert recall("carried", lab.load(), "op-1")

    lab.load().append(foreign)  # by somebody who does not know that something has to be carried on
    assert recall("carried", lab.load(), "op-1")
    recovery.plain_expiry(lab.load(), recovery.all_but_current(lab.load()))
    assert recall("carried", lab.load(), "op-1") is None


def test_only_operations_in_effect_are_noted_when_their_snapshots_go(lab):
    good = do(lab, "decided", A)
    do(lab, "decided", B)
    recovery.plain_rollback(lab.load(), good)
    do(lab, "decided", C)
    recovery.expiry(lab.load(), recovery.all_but_current(lab.load()))
    found = {o: entry["state"] for o, entry in entries(lab.load().metadata).items()}
    assert found == {"op-1": KEPT, "op-2": DONE, "op-3": DONE}
    do(lab, "decided", A)
    with pytest.raises(Undecided, match="is gone"):  # it was never decided, and still is not
        do(lab, "decided", B)


# --- F19: deleting --------------------------------------------------------------------------------


def clean(lab: Lab, strategy: str, at=None, **more) -> list[str]:
    """Runs a cleaner in this process. ``at`` is a point and what others do then."""
    warehouse = catalogs.warehouse(lab.directory)
    make_disposable(warehouse, "test")
    registry = Registry(lab.catalog())
    registry.create()
    config = {
        "strategy": strategy,
        "window": 0.0,
        "expire": False,
        "journal": str(lab.journal),
        "warehouse": warehouse,
        "catalog": "test",
        "inventory": str(lab.directory / "inventory.json"),
        "registry": registry,
        **more,
    }
    observer = Observer(Journal(lab.directory / "cleaner.jsonl", 1, {"writer": "cleaner"}))
    if at:
        point, action = at
        observer.reach = lambda reached: action() if reached == point else None
    before = set(stored(lab.load()))
    observed.watch(Observer())  # that of a writer that waits for us would wait for itself
    Cleaner(lab.load, config, observer).run()
    observed.watch(Observer())
    return sorted(before - set(stored(lab.load())))


def litter(lab: Lab) -> Path:
    """A file that nobody needs, so that there is something to do. Otherwise there is no fence."""
    orphan = lab.inspect().directory / "data" / "orphan.parquet"
    orphan.write_text("of a writer that is dead")
    return orphan


def everything(lab: Lab) -> tuple[str, dict[str, bytes]]:
    """The version that the catalog points to, and all that is in the warehouse."""
    root = Path(catalogs.warehouse(lab.directory)[7:])
    files = {str(p.relative_to(root)): p.read_bytes() for p in root.rglob("*") if p.is_file()}
    files.pop(maintenance.MARKER, None)
    return lab.load().metadata_location, files


def plan_of(lab: Lab) -> dict:
    return json.loads((lab.directory / "inventory.json").read_text())


def ended(lab: Lab) -> dict:
    """What the maintenance has said about itself."""
    return maintenance.last_word(read_journal(lab.directory / "cleaner.jsonl"), "cleaner", 1)


def test_expiring_snapshots_deletes_no_file(lab):
    do(lab, "lineage", A, change("op-2", "remove", "a"), C)
    before = set(stored(lab.load()))
    recovery.plain_expiry(lab.load(), recovery.all_but_current(lab.load()))
    assert before < set(stored(lab.load()))
    assert any(name.endswith(".parquet") for name in clean(lab, "unreferenced"))


def test_a_writer_whose_files_are_gone_is_told_that_it_has_succeeded(lab):
    """The files are deleted between writing and committing. Nobody checks that they are there."""
    do(lab, "lineage", A)
    lab.writer("lineage", "late", at=(METADATA, lambda: clean(lab, "unreferenced"))).perform(B)
    assert read_journal(lab.journal)[-1]["how"] == "committed"
    with pytest.raises(FileNotFoundError):
        lab.load()


def test_if_only_its_data_file_is_gone_the_table_opens_and_the_report_fails(lab):
    do(lab, "lineage", A)
    lab.writer("lineage", "late", at=(DATA, lambda: clean(lab, "unreferenced"))).perform(B)
    found = lab.inspect()
    assert list(found.damage()) == [found.current]
    with pytest.raises(FileNotFoundError):
        lab.load().scan().to_arrow()


@pytest.mark.parametrize("point", [DATA, METADATA])
def test_a_fence_makes_the_late_writer_plan_again(lab, point):
    do(lab, "lineage", A)
    late = lab.writer("lineage", "late", at=(point, lambda: clean(lab, "fenced")))
    late.perform(B)
    assert lab.ids() == ["a", "b"]
    assert not lab.inspect().damage()


def test_a_fence_has_to_be_a_snapshot(lab, monkeypatch):
    """A change of a property is a commit as well, and nobody who appends compares it."""

    def build(cleaner: Cleaner) -> None:
        with cleaner._load().transaction() as transaction:
            transaction.set_properties({"failure-lab.fence": "true"})

    monkeypatch.setattr(Cleaner, "_build_fence", build)
    do(lab, "lineage", A)
    # The catalog refuses it only if the version was replaced after the library had looked at it.
    lab.writer("lineage", "late", at=(DATA, lambda: clean(lab, "fenced"))).perform(B)
    assert lab.inspect().damage()


def test_a_fence_does_not_hold_a_library_that_repeats_commits(tmp_path, monkeypatch):
    lab = Lab(tmp_path, {TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1"})
    do(lab, "lineage", A)
    with pytest.raises(Deferred, match="repeat a refused commit"):
        clean(lab, "fenced")

    # Without that check:
    load = lab.load

    class Claims:
        """Says that the library does not repeat commits, though it does."""

        def __init__(self, table) -> None:
            self._table = table
            self.properties = {**table.properties, **NO_RETRY}

        def __getattr__(self, name):
            return getattr(self._table, name)

    def blind_clean() -> None:
        lab.load = lambda: Claims(load())
        clean(lab, "fenced")
        lab.load = load

    lab.writer("operation-id", "late", at=(DATA, blind_clean)).perform(B)
    assert lab.inspect().damage()


def test_the_files_have_to_be_listed_before_the_fence_is_built(lab):
    """Whoever begins after the fence is not held by it, so its files must not be on the list."""
    do(lab, "lineage", A)
    clean(lab, "fenced")

    def list_and_delete_only_now() -> None:
        table, warehouse = lab.load(), catalogs.warehouse(lab.directory)
        needed = references(table)
        remove(warehouse, "test", [p for n, p in stored(table).items() if n not in needed])

    lab.writer("lineage", "new", at=(DATA, list_and_delete_only_now)).perform(B)
    assert lab.inspect().damage()


@pytest.mark.parametrize("strategy", ["fenced", "leases"])
def test_a_file_that_appears_after_the_list_was_made_is_not_deleted(lab, monkeypatch, strategy):
    """The right order, in the strategies themselves: list, then the fence or the registry."""
    do(lab, "lineage", A)
    litter(lab)
    young = next(iter(stored(lab.load()).values())).parent.parent / "data" / "young.parquet"
    where, what = {"fenced": (Cleaner, "_build_fence"), "leases": (Registry, "active")}[strategy]
    really = getattr(where, what)

    def and_somebody_begins(*arguments):
        result = really(*arguments)
        young.write_text("of a writer that has just begun")
        return result

    monkeypatch.setattr(where, what, and_somebody_begins)
    clean(lab, strategy)
    assert young.exists()


def test_who_commits_between_the_list_and_the_fence_keeps_its_files(lab, monkeypatch):
    """So what is needed has to be read after the fence, and not together with the list."""
    do(lab, "lineage", A)
    transaction = lab.load().transaction()
    row = {"order_id": "b", "status": "placed", "amount_cents": 1, "version": 1}
    row["order_date"] = date(2026, 1, 5)
    transaction.append(SCHEMA.as_arrow().empty_table().from_pylist([row], SCHEMA.as_arrow()))
    build = Cleaner._build_fence

    def a_little_later(cleaner: Cleaner) -> None:
        if transaction.table_metadata.current_snapshot_id not in known():
            transaction.commit_transaction()
        build(cleaner)

    def known() -> list[int]:
        return [snapshot.snapshot_id for snapshot in lab.load().snapshots()]

    monkeypatch.setattr(Cleaner, "_build_fence", a_little_later)
    clean(lab, "fenced")
    assert lab.ids() == ["a", "b"]
    assert not lab.inspect().damage()


def test_maintenance_twice_does_not_make_the_table_forget(lab):
    """The first version of the fence did. See F19, "The first run was wrong"."""
    do(lab, "carried", A)
    for _ in range(2):
        litter(lab)
        clean(lab, "fenced", expire=True)
    # The two fences, and what was current before them. The next commit with rows ends that.
    assert len(lab.load().snapshots()) == 3
    do(lab, "carried", A)
    assert lab.ids() == ["a"]


def test_after_going_back_behind_the_fence_the_old_attempt_is_still_refused(lab):
    """Another hypothesis that was wrong, for the same reason: the numbers do not go back."""
    good = do(lab, "lineage", A)

    def clean_and_go_back() -> None:
        clean(lab, "fenced")
        recovery.plain_rollback(lab.load(), good)

    with pytest.raises(ValueError, match="older than last sequence number"):
        lab.writer("lineage", "late", at=(DATA, clean_and_go_back)).perform(B)
    assert lab.ids() == ["a"]
    assert not lab.inspect().damage()


def test_somebody_who_is_registered_postpones_the_cleaning(lab):
    do(lab, "lineage", A)
    litter(lab)
    registry = Registry(lab.catalog())
    registry.create()
    registry.enter("report", "reader", "a long query")
    for strategy in ("leases", "fenced"):
        with pytest.raises(Deferred, match="a long query"):
            clean(lab, strategy)
    registry.enter("report", "writer", "op-9")
    with pytest.raises(Deferred, match="op-9"):
        clean(lab, "leases")
    clean(lab, "fenced")  # a writer is held by the fence, whatever the registry says
    registry.leave("report")
    clean(lab, "leases")
    assert registry.active() == []


CLEANERS = ("current-only", "unreferenced", "older-than", "by-report", "leases", "fenced")
EVERY_CLEANER = (*CLEANERS, "delete-first")


@pytest.mark.parametrize("expire", [False, True])
@pytest.mark.parametrize("strategy", EVERY_CLEANER)
def test_a_dry_run_changes_nothing_and_a_run_does_what_it_said(lab, strategy, expire):
    """Until 7B, a dry run expired snapshots, and that of ``fenced`` built a fence."""
    do(lab, "lineage", A, change("op-2", "reprice", "a", 5), C)
    litter(lab)
    log = Journal(lab.journal, 9, {"writer": "dead"})
    log.append({"step": "creates", "file": "orphan.parquet"})  # for ``by-report``
    before = everything(lab)
    assert clean(lab, strategy, dry_run=True, expire=expire) == []
    assert everything(lab) == before
    plan = plan_of(lab)
    assert plan["only_a_plan"] and plan["only_if"]
    assert {entry["file"] for entry in plan["files"]} == set(stored(lab.load()))
    assert all(len(entry["sha256"]) == 64 for entry in plan["files"])
    assert ("expired" in plan["changes"]) == bool(plan["expires"]) == expire
    assert ("fence" in plan["changes"]) == (strategy == "fenced")
    said = ended(lab)
    assert said["state"] == "planned"
    assert said["deleted"] == 0

    announced = sorted(e["file"] for e in plan["files"] if e["decision"] == "delete")
    assert announced
    assert clean(lab, strategy, expire=expire) == announced
    assert ended(lab)["state"] == "finished"


def test_a_dry_run_could_not_change_anything_if_it_wanted_to(lab):
    """It has a table without a catalog and storage that it cannot write to."""
    do(lab, "lineage", A)
    before, table = everything(lab), maintenance.frozen(lab.load())
    with pytest.raises(maintenance.ReadOnly):
        table.append(SCHEMA.as_arrow().empty_table())
    with pytest.raises(NotImplementedError):  # by its catalog, which is none
        recovery.plain_rollback(table, table.metadata.current_snapshot_id)
        with table.transaction() as transaction:
            transaction.set_properties({"a": "b"})
    with pytest.raises(maintenance.ReadOnly):
        table.io.delete(table.metadata_location)
    assert everything(lab) == before


def test_a_step_that_forgets_to_ask_cannot_change_anything_in_a_dry_run(lab, monkeypatch):
    """Each step asks whether it is a dry run. If one of them did not, there is still the table."""
    do(lab, "lineage", A, C)
    litter(lab)
    before = everything(lab)
    monkeypatch.setattr(Cleaner, "_fence", lambda self: self._again(self._build_fence))
    with pytest.raises(maintenance.ReadOnly):
        clean(lab, "fenced", dry_run=True)
    assert everything(lab) == before


@pytest.mark.parametrize("strategy", ["leases", "fenced"])
def test_a_dry_run_says_that_a_run_would_be_put_off(lab, strategy):
    do(lab, "lineage", A, C)
    litter(lab)
    registry = Registry(lab.catalog())
    registry.create()
    registry.enter("report", "reader", "a long query")
    before = everything(lab)
    clean(lab, strategy, dry_run=True, expire=True)
    assert everything(lab) == before
    assert "a long query" in plan_of(lab)["would_be_deferred"]
    assert ended(lab)["state"] == "planned"


def test_a_plan_is_no_permission(lab):
    """Between the plan and the run, somebody publishes a file that the plan wanted to delete."""
    do(lab, "lineage", A, change("op-2", "reprice", "a", 5))
    before = lab.load()
    recovery.plain_rollback(before, before.snapshots()[0].snapshot_id)
    clean(lab, "current-only", dry_run=True)
    plan = lab.directory / "plan.json"
    plan.write_text((lab.directory / "inventory.json").read_text())
    new = before.snapshots()[-1]
    in_plan = {e["file"] for e in plan_of(lab)["files"] if e["decision"] == "delete"}
    assert f"metadata/{Path(new.manifest_list).name}" in in_plan
    lab.load().manage_snapshots().set_current_snapshot(new.snapshot_id).commit()

    late = litter(lab)  # and somebody else leaves a file that nobody has agreed to delete
    gone = clean(lab, "current-only", plan=str(plan))
    assert lab.ids() == ["a"]
    assert [version for *_, version in lab.orders()] == [2]
    assert late.exists()
    assert set(gone) < in_plan
    notes = {e["file"]: e.get("note") for e in plan_of(lab)["files"]}
    assert "not in the plan" in notes["data/orphan.parquet"]


def test_a_file_that_was_replaced_since_the_plan_is_not_deleted(lab):
    do(lab, "lineage", A)
    orphan, other = litter(lab), lab.inspect().directory / "data" / "other.parquet"
    other.write_text("another one")
    clean(lab, "unreferenced", dry_run=True)
    plan = lab.directory / "plan.json"
    plan.write_text((lab.directory / "inventory.json").read_text())
    orphan.write_text("something new with an old name")
    assert clean(lab, "unreferenced", plan=str(plan)) == ["data/other.parquet"]
    assert orphan.exists()


def test_a_file_that_is_replaced_during_the_run_is_not_deleted(lab):
    do(lab, "lineage", A)
    orphan, other = litter(lab), lab.inspect().directory / "data" / "other.parquet"
    other.write_text("another one")

    def replace() -> None:  # after "orphan", which is deleted first
        assert not orphan.exists()
        other.unlink()
        other.write_text("a new file")

    assert clean(lab, "unreferenced", at=(maintenance.DELETING, replace)) == ["data/orphan.parquet"]
    assert other.read_text() == "a new file"


# --- what it says about itself --------------------------------------------------------------------


def test_maintenance_that_has_nothing_to_do_does_nothing(lab):
    """Also no fence. Otherwise each run would add a snapshot, and the next one would expire it."""
    do(lab, "carried", A, C)
    for strategy in CLEANERS[1:]:
        clean(lab, strategy, expire=True)
        before = everything(lab)
        assert clean(lab, strategy, expire=True) == []
        assert everything(lab) == before
        assert ended(lab)["state"] == "nothing"


def test_it_says_whether_it_had_changed_something_before_it_gave_up(lab):
    do(lab, "lineage", A, C)
    litter(lab)
    registry = Registry(lab.catalog())
    registry.create()
    registry.enter("report", "reader", "a long query")
    for expire, state, changes in ((False, "untouched", []), (True, "expired", ["expired"])):
        before = everything(lab)
        with pytest.raises(Deferred):
            clean(lab, "leases", expire=expire)
        assert (everything(lab) == before) == (state == "untouched")
        assert [ended(lab)[key] for key in ("state", "changes", "deleted")] == [state, changes, 0]


def test_a_reader_who_comes_while_the_fence_is_built_is_noticed(lab, monkeypatch):
    """The first look is there to save a useless fence. The second one is the one that protects."""
    do(lab, "lineage", A)
    orphan, registry, build = litter(lab), Registry(lab.catalog()), Cleaner._build_fence
    registry.create()

    def and_somebody_reads(cleaner: Cleaner) -> None:
        build(cleaner)
        registry.enter("report", "reader", "a long query")

    monkeypatch.setattr(Cleaner, "_build_fence", and_somebody_reads)
    with pytest.raises(Deferred, match="a long query"):
        clean(lab, "fenced")
    assert orphan.exists()
    assert (ended(lab)["state"], ended(lab)["changes"]) == ("expired", ["fence"])


@pytest.mark.parametrize("landed", [True, False])
def test_it_does_not_say_more_about_a_lost_answer_than_it_knows(lab, monkeypatch, landed):
    do(lab, "lineage", A, C)
    orphan, really = litter(lab), recovery.expiry

    def expire(table, snapshots) -> None:
        if landed:
            really(table, snapshots)
        raise ConnectionError("the server closed the connection")

    monkeypatch.setattr(maintenance, "expiry", expire)
    with pytest.raises(maintenance.Unknown, match="nobody has said"):
        clean(lab, "unreferenced", expire=True)
    assert orphan.exists()
    assert ended(lab)["state"] == "unknown"
    monkeypatch.undo()
    clean(lab, "unreferenced", expire=True)  # it does not matter. The next run looks for itself
    assert ended(lab)["state"] == "finished"
    assert not orphan.exists()


def test_a_killed_maintenance_has_said_nothing():
    said = maintenance.last_word(
        [{"writer": "cleaner", "attempt": 1, "step": "begins"}], "cleaner", 1
    )
    assert said["state"] == "unknown"


# --- one name, several files ----------------------------------------------------------------------


def two_with_one_name(lab: Lab) -> tuple[Path, Path]:
    """The table has the first one. PyIceberg can add files that others have written."""
    do(lab, "lineage", A)
    data = lab.inspect().directory / "data"
    needed, orphan = data / "day=1" / "part-0.parquet", data / "day=2" / "part-0.parquet"
    row = {"order_id": "b", "status": "open", "amount_cents": 1, "version": 1}
    row["order_date"] = date(2026, 1, 5)
    plain = pa.schema([field.remove_metadata() for field in SCHEMA.as_arrow()])
    for path in (needed, orphan):
        path.parent.mkdir()
        pq.write_table(pa.Table.from_pylist([row], plain), path)
    lab.load().add_files([f"file://{needed}"])
    return needed, orphan


def test_a_dry_run_that_breaks_leaves_no_plan(lab, monkeypatch):
    """Half a plan would look like a whole one."""
    do(lab, "lineage", A)
    litter(lab)

    def breaks(*_, **__):
        raise OSError("the storage does not answer")

    monkeypatch.setattr(maintenance, "stored", breaks)
    with pytest.raises(OSError, match="does not answer"):
        clean(lab, "unreferenced", dry_run=True)
    assert not (lab.directory / "inventory.json").exists()
    assert ended(lab)["state"] == "unknown"
    assert ended(lab)["reason"] == "OSError"


def test_files_with_one_name_in_two_directories_are_two_files(lab):
    needed, _ = two_with_one_name(lab)
    assert {"data/day=1/part-0.parquet", "data/day=2/part-0.parquet"} < set(stored(lab.load()))
    assert lab.inspect().storage()["data"]["unreferenced"] == ["day=2/part-0.parquet"]
    assert clean(lab, "unreferenced") == ["data/day=2/part-0.parquet"]
    assert needed.exists()
    assert sorted(lab.load().scan().to_arrow()["order_id"].to_pylist()) == ["a", "b"]
    with pytest.raises(ValueError, match="without the numbers"):
        lab.ids()  # it would look as if everything in this file were empty


def test_the_judge_tells_two_files_with_one_name_apart(lab):
    needed, _ = two_with_one_name(lab)
    needed.unlink()
    assert list(lab.inspect().damage().values()) == [["day=1/part-0.parquet"]]


def test_a_name_in_a_log_that_fits_two_files_deletes_neither(lab):
    needed, orphan = two_with_one_name(lab)
    log = Journal(lab.journal, 9, {"writer": "dead"})
    log.append({"step": "creates", "file": "part-0.parquet"})
    with pytest.raises(Deferred, match="several files with the name"):
        clean(lab, "by-report")
    assert needed.exists()
    assert orphan.exists()


def test_a_link_among_the_files_of_a_table_is_refused(lab):
    do(lab, "lineage", A)
    orphan = litter(lab)
    orphan.with_name("another-name.parquet").symlink_to(orphan)
    with pytest.raises(Deferred, match="is a link"):
        clean(lab, "unreferenced")
    assert orphan.exists()


def test_the_judge_misses_no_kind_of_file(lab):
    do(lab, "lineage", A, C)
    found, needed = lab.inspect(), references(lab.load())
    for name, path in stored(lab.load()).items():
        if name.endswith(Path(found.location).name):
            continue  # without this one, there is nothing to look at
        content = path.read_bytes()
        path.unlink()
        assert name in needed
        lost = name.partition("/")[2]
        assert any(lost in missing for missing in found.damage().values()), name
        path.write_bytes(content)
    assert not found.damage()


def test_older_versions_of_the_metadata_are_a_part_of_the_table(lab):
    """No snapshot refers to them, but they say what was current when."""
    do(lab, "lineage", A, C)
    clean(lab, "unreferenced")
    assert not lab.inspect().damage()
    clean(lab, "current-only")
    assert "log of versions" in lab.inspect().damage()


def test_reports_of_failure_do_not_cover_a_commit_that_nobody_heard_of(lab):
    """The log of a writer that died after its commit, and that of one that was refused."""
    log = Journal(lab.directory / "log.jsonl", 1, {"writer": "one"})
    for step, details in (
        ("creates", {"file": "published.parquet"}),
        ("confirmed", {}),  # seen by the lab, inside of the library. The writer has not said it
    ):
        log.append({"step": step, **details})
    other = Journal(lab.directory / "log.jsonl", 1, {"writer": "two"})
    for step, details in (
        ("creates", {"file": "refused.parquet"}),
        ("conflict", {}),
        ("creates", {"file": "good.parquet"}),
        ("done", {}),
    ):
        other.append({"step": step, **details})
    found = maintenance.reported_as_failed(lab.directory / "log.jsonl", 0.0)
    assert found == {"published.parquet", "refused.parquet"}
    assert maintenance.reported_as_failed(lab.directory / "log.jsonl", 60.0) == {"refused.parquet"}


def test_a_cleaning_that_stops_after_the_first_file_can_be_done_again(lab):
    do(lab, "lineage", A, change("op-2", "reprice", "a", 5), C)
    recovery.plain_expiry(lab.load(), recovery.all_but_current(lab.load()))

    def stop() -> None:
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        clean(lab, "unreferenced", at=(maintenance.DELETING, stop))
    assert not lab.inspect().damage()
    assert clean(lab, "unreferenced")
    assert not lab.inspect().damage()
    assert clean(lab, "unreferenced") == []


def test_nothing_is_deleted_outside_of_a_warehouse_that_is_marked_for_it(lab, tmp_path_factory):
    do(lab, "lineage", A)
    warehouse = catalogs.warehouse(lab.directory)
    file = next(iter(stored(lab.load()).values()))
    with pytest.raises(NotDisposable, match="not marked"):  # like those of earlier experiments
        remove(warehouse, "test", [file])
    make_disposable(warehouse, "test")
    with pytest.raises(NotDisposable, match="not marked"):
        remove(warehouse, "another-run", [file])

    elsewhere = tmp_path_factory.mktemp("elsewhere") / "data"
    elsewhere.mkdir()
    precious = elsewhere / "precious.parquet"
    precious.write_text("precious")
    link = file.parent.parent / "data" / "link.parquet"
    link.parent.mkdir(exist_ok=True)
    link.symlink_to(precious)
    inner = link.with_name("inner.parquet")
    inner.symlink_to(file)
    unknown = file.parent.parent / "data" / "notes.txt"
    unknown.write_text("notes")
    for bad in (precious, link, inner, unknown, Path(warehouse[7:]) / maintenance.MARKER):
        with pytest.raises(NotDisposable, match="not a file of a table"):
            remove(warehouse, "test", [file, bad])
        assert file.exists()  # one that is wrong stops all
        assert bad.exists()
