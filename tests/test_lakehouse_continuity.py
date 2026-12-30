"""The contract that keeps the memory of a table, taken apart. On real tables, with SQLite."""

import pytest

pytest.importorskip("pyiceberg", reason="needs: uv sync --extra lakehouse")

from pyiceberg.types import StringType

from failure_lab.lakehouse import recovery
from failure_lab.lakehouse.catalogs import SCHEMA
from failure_lab.lakehouse.memory import (
    AGAIN,
    DROPPED,
    KEPT,
    LEDGER,
    MEMORY,
    THROUGH,
    Undecided,
    breaches,
    carried,
    declared,
    entries,
    remember,
)
from test_lakehouse_recovery import NO_RETRY, A, B, C, clean, do, everything, litter
from test_lakehouse_tables import Lab, change

MEMORIES = ("carried", "ledger", "decided")


def table_with(tmp_path, memory: str) -> Lab:
    return Lab(tmp_path, NO_RETRY | declared(memory))


def foreign(lab: Lab) -> int:
    """A snapshot by somebody who does not know the contract."""
    table = lab.load()
    table.append(SCHEMA.as_arrow().empty_table())
    return table.metadata.current_snapshot_id


def forget_all_but_the_current(lab: Lab) -> None:
    recovery.plain_expiry(lab.load(), recovery.all_but_current(lab.load()))


def change_properties(lab: Lab, remove: list[str] = [], **new: str) -> None:  # noqa: B006
    with lab.load().transaction() as transaction:
        if remove:
            transaction.remove_properties(*remove)
        if new:
            transaction.set_properties(new)


@pytest.mark.parametrize("memory", MEMORIES)
def test_changes_without_a_snapshot_take_nothing_away(tmp_path, memory):
    lab = table_with(tmp_path, memory)
    last = do(lab, memory, A, B)
    before = carried(lab.load().metadata), entries(lab.load().metadata)
    with lab.load().update_schema() as schema:
        schema.add_column("channel", StringType())
    with lab.load().update_spec() as spec:
        spec.add_identity("order_date")
    change_properties(lab, comment="new")
    metadata = lab.load().metadata
    assert metadata.current_snapshot_id == last  # none of the three has made one
    assert (carried(metadata), entries(metadata)) == before
    assert breaches(memory, metadata) == []
    do(lab, f"{memory}-checked", A, B, C)
    assert lab.ids() == ["a", "b", "c"]


@pytest.mark.parametrize("memory", MEMORIES)
def test_a_new_table_has_nothing_to_remember_and_that_is_no_breach(tmp_path, memory):
    lab = table_with(tmp_path, memory)
    assert breaches(memory, lab.load().metadata) == []
    do(lab, f"{memory}-checked", A)
    assert lab.ids() == ["a"]


@pytest.mark.parametrize("memory", MEMORIES)
def test_who_relies_on_another_memory_than_the_table_has_is_told(tmp_path, memory):
    lab = Lab(tmp_path, NO_RETRY)
    do(lab, "lineage", A)
    assert "does not say" in breaches(memory, lab.load().metadata)[0]
    other = MEMORIES[MEMORIES.index(memory) - 1]
    change_properties(lab, **{MEMORY: declared(other)[MEMORY]})
    assert f"the memory {other}/1" in breaches(memory, lab.load().metadata)[0]
    change_properties(lab, **{MEMORY: f"{memory}/2"})  # by a later version of this lab
    assert f"{memory}/2, and not {memory}/1" in breaches(memory, lab.load().metadata)[0]
    before = everything(lab)
    with pytest.raises(Undecided, match="cannot be trusted"):
        do(lab, f"{memory}-checked", A)
    assert everything(lab) == before


def test_the_next_commit_that_keeps_to_the_contract_closes_the_gap(tmp_path):
    lab = table_with(tmp_path, "carried")
    do(lab, "carried", A)
    foreign(lab)
    do(lab, "carried-checked", B)
    forget_all_but_the_current(lab)
    do(lab, "carried-checked", A, B, C)
    assert lab.ids() == ["a", "b", "c"]


def test_the_mark_never_goes_back(tmp_path):
    """An earlier operation that is done late says nothing about the ones after it."""
    lab = table_with(tmp_path, "carried")
    do(lab, "carried", A, B)
    assert remember("carried", lab.load().metadata, "op-1")[THROUGH] == "op-2"
    assert remember("carried", lab.load().metadata, "op-3")[THROUGH] == "op-3"


def test_our_fence_has_the_mark_itself(tmp_path):
    """Our own expiry would keep an older snapshot for it. That of somebody else would not."""
    lab = table_with(tmp_path, "carried")
    do(lab, "carried", A, B)
    litter(lab)
    clean(lab, "fenced")
    forget_all_but_the_current(lab)
    assert carried(lab.load().metadata) == {THROUGH: "op-2"}
    do(lab, "carried-checked", A, B, C)
    assert lab.ids() == ["a", "b", "c"]


def test_a_mark_that_is_gone_is_noticed_although_no_operation_is_named(tmp_path):
    lab = table_with(tmp_path, "carried")
    do(lab, "carried", A)
    foreign(lab)
    forget_all_but_the_current(lab)
    assert "how far its producer had come" in breaches("carried", lab.load().metadata)[0]


def test_our_own_expiry_does_not_remove_the_last_mark(tmp_path):
    """Before the next commit, the mark is only in a snapshot that is not the current one."""
    lab = table_with(tmp_path, "carried")
    do(lab, "carried", A)
    marked = do(lab, "carried", B)
    last = foreign(lab)
    recovery.expiry(lab.load(), recovery.all_but_current(lab.load()))
    assert {s.snapshot_id for s in lab.load().snapshots()} == {marked, last}
    before = everything(lab)
    recovery.expiry(lab.load(), recovery.all_but_current(lab.load()))
    assert everything(lab) == before  # nothing is left that could go
    do(lab, "carried", A, B, C)
    recovery.expiry(lab.load(), recovery.all_but_current(lab.load()))
    assert len(lab.load().snapshots()) == 1
    do(lab, "carried", A, B, C)
    assert lab.ids() == ["a", "b", "c"]


@pytest.mark.parametrize("memory", MEMORIES)
def test_a_table_can_still_be_used_after_our_maintenance(tmp_path, memory):
    """Until 7B it expired the snapshots of ``decided`` without a word, and writers gave up."""
    lab = table_with(tmp_path, memory)
    do(lab, memory, A, change("op-2", "reprice", "a", 5), C)
    for _ in range(3):
        litter(lab)
        clean(lab, "fenced", expire=True)
    assert breaches(memory, lab.load().metadata) == []
    do(lab, f"{memory}-checked", A, change("op-2", "reprice", "a", 5), C)
    assert [(row[0], row[-1]) for row in lab.orders()] == [("a", 2), ("c", 1)]


# --- going back with a mark -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("second", "third", "through", "after"),
    [
        (AGAIN, AGAIN, "op-1", ["a", "b", "c"]),
        (DROPPED, DROPPED, "op-3", ["a"]),
        (DROPPED, AGAIN, "op-2", ["a", "c"]),
    ],
)
def test_a_rollback_moves_the_mark_to_where_the_decisions_say(
    tmp_path, second, third, through, after
):
    lab = table_with(tmp_path, "carried")
    good = do(lab, "carried", A)
    do(lab, "carried", B, C)
    recovery.rollback(lab.load(), good, {"op-2": second, "op-3": third})
    current = lab.load().current_snapshot()
    assert current.summary.additional_properties[THROUGH] == through
    forget_all_but_the_current(lab)
    do(lab, "carried-checked", A, B, C)
    assert lab.ids() == after


def test_a_rollback_that_the_mark_cannot_express_is_refused(tmp_path):
    lab = table_with(tmp_path, "carried")
    good = do(lab, "carried", A)
    do(lab, "carried", B, C)
    before = everything(lab)
    with pytest.raises(recovery.CannotBeSaid, match="op-2 would be taken for done"):
        recovery.rollback(lab.load(), good, {"op-2": AGAIN, "op-3": DROPPED})
    with pytest.raises(recovery.DecisionMissing, match="op-3"):
        recovery.rollback(lab.load(), good, {"op-2": AGAIN})
    assert everything(lab) == before


# --- what can be noticed --------------------------------------------------------------------------


def test_entries_that_are_gone_or_strange_are_noticed(tmp_path):
    lab = table_with(tmp_path, "ledger")
    do(lab, "ledger", A, B)
    entry = lab.load().properties[f"{LEDGER}op-1"]
    change_properties(lab, remove=[f"{LEDGER}op-1"])
    assert breaches("ledger", lab.load().metadata) == [
        "op-1 left a snapshot, and there is no entry"
    ]
    change_properties(lab, **{f"{LEDGER}op-1": entry.replace("done", "again")})
    assert "not for ledger" in breaches("ledger", lab.load().metadata)[0]
    change_properties(lab, **{f"{LEDGER}op-1": entry.replace("done", KEPT)})
    assert breaches("ledger", lab.load().metadata) == []
    for broken in ("{", "{}", "[]"):
        change_properties(lab, **{f"{LEDGER}op-1": broken})
        assert breaches("ledger", lab.load().metadata) == ["an entry of the ledger cannot be read"]


def test_an_operation_beyond_the_mark_is_noticed(tmp_path):
    """Two programs work for one producer, and one of them has another memory."""
    lab = table_with(tmp_path, "carried")
    do(lab, "carried", A)
    do(lab, "lineage", B)
    assert breaches("carried", lab.load().metadata) == [
        "op-2 left a snapshot, and the mark only goes to op-1"
    ]


def test_what_nobody_can_notice(tmp_path):
    """The limit of all this: without the entries and the snapshots, a table has no past.

    The declaration is still there, and what is left looks like a table that has just begun.
    """
    lab = table_with(tmp_path, "ledger")
    do(lab, "ledger", A)
    change_properties(lab, remove=[f"{LEDGER}op-1"])
    foreign(lab)
    forget_all_but_the_current(lab)
    assert breaches("ledger", lab.load().metadata) == []
    do(lab, "ledger-checked", A)
    assert lab.ids() == ["a", "a"]


@pytest.mark.parametrize("memory", MEMORIES)
def test_only_the_owner_can_say_what_an_old_table_contains(tmp_path, memory):
    lab = Lab(tmp_path, NO_RETRY)
    do(lab, "lineage", A, B)
    forget_all_but_the_current(lab)
    with pytest.raises(Undecided, match="does not say"):
        do(lab, f"{memory}-checked", A)
    recovery.adopt(lab.load(), memory, ["op-1", "op-2"])
    do(lab, f"{memory}-checked", A, B, C)
    forget_all_but_the_current(lab)
    if memory != "decided":  # which wants to be told of that, see F19
        do(lab, f"{memory}-checked", A, B, C)
    assert lab.ids() == ["a", "b", "c"]
