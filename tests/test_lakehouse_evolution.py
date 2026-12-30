"""F18, taken apart: how a writer finds its columns, and how that is judged. With SQLite."""

import json
from datetime import date

import pytest

pytest.importorskip("pyiceberg", reason="needs: uv sync --extra lakehouse")


from failure_lab.journal import read_journal
from failure_lab.lakehouse import evolution_experiment as f18
from failure_lab.lakehouse.catalogs import SCHEMA
from failure_lab.lakehouse.evolution import CHANGED, LATER, PARTITIONED, READ, WRITTEN
from failure_lab.lakehouse.evolution_experiment import (
    AMOUNT,
    NEW,
    ORDER,
    STATUS,
    contents,
    differing,
    partition_by,
    same,
    shape,
)
from failure_lab.lakehouse.independent import _fits
from failure_lab.lakehouse.scenarios import METADATA, PLANNED
from failure_lab.lakehouse.stage import Stage
from failure_lab.lakehouse.writer import BUILT_FOR, MEANING, Rejected, as_arrow, for_the_table
from test_lakehouse_recovery import NO_RETRY, A, B, do
from test_lakehouse_tables import Lab, change

BY_NUMBER = ("by-id", "contract")
CHEAPER = change("op-9", "reprice", "a", -30)


@pytest.fixture
def lab(tmp_path) -> Lab:
    lab = Lab(tmp_path, NO_RETRY | {MEANING: BUILT_FOR})
    do(lab, "lineage", A, B)
    return lab


def by_order(lab: Lab) -> dict[str, dict]:
    return {str(row[ORDER]): row for row in contents(lab.load())}


# --- how a writer finds its columns ---------------------------------------------------------------


def test_only_the_names_are_handed_over_or_the_numbers_as_well():
    row = {"order_id": "a", "status": "open", "amount_cents": 1, "version": 1}
    row["order_date"] = date(2026, 1, 5)
    plain = for_the_table("by-name", [row], SCHEMA)
    assert all(field.metadata is None and not field.nullable for field in plain.schema)
    numbered = for_the_table("by-id", [row], SCHEMA)
    assert [f.metadata[b"PARQUET:field_id"] for f in numbered.schema] == [
        b"1",
        b"2",
        b"3",
        b"4",
        b"5",
    ]
    assert numbered == as_arrow([row]) == for_the_table("pinned", [row], SCHEMA)


@pytest.mark.parametrize("strategy", BY_NUMBER)
def test_an_order_is_changed_under_the_new_names_of_its_columns(lab, strategy):
    """It has to read before it writes. Both go by the numbers."""
    f18.rename_amount(lab.load())
    with lab.load().update_schema() as schema:
        schema.rename_column("order_id", "id")
    do(lab, strategy, CHEAPER, change("op-10", "pay", "b"))
    rows = by_order(lab)
    assert (rows["a"][AMOUNT], rows["b"][STATUS]) == (70, "paid")
    assert len(rows) == 2


@pytest.mark.parametrize(
    ("strategy", "kept"), [("by-id", None), ("by-name", None), ("contract", "x")]
)
def test_who_writes_whole_rows_decides_about_columns_that_it_does_not_know(lab, strategy, kept):
    f18.add_channel(lab.load())
    f18._rewrite(lab.load(), lambda row: row | {NEW: "x"})
    do(lab, strategy, CHEAPER)
    rows = by_order(lab)
    assert (rows["a"][AMOUNT], rows["a"][NEW]) == (70, kept)
    assert rows["b"][NEW] == "x"  # was not touched


def test_the_names_of_the_moment_are_believed(lab):
    """The amount with tax is read as the amount, changed, and written back as such."""
    f18.reuse_optional_amount(lab.load())
    assert by_order(lab)["a"][NEW] == 119
    do(lab, "by-name", CHEAPER)
    assert (by_order(lab)["a"][AMOUNT], by_order(lab)["a"][NEW]) == (None, 89)


def test_pinned_goes_on_only_with_the_schema_that_it_was_built_for(lab):
    do(lab, "pinned", CHEAPER)
    f18.add_channel(lab.load())
    before = lab.load().metadata_location
    with pytest.raises(Rejected, match="built for schema 0, and the table has 1"):
        do(lab, "pinned", change("op-10", "pay", "b"))
    do(lab, "pinned", CHEAPER)  # it is done already, and that is no question of the schema
    assert lab.load().metadata_location == before


@pytest.mark.parametrize(
    ("spoil", "reason"),
    [
        (lambda lab: f18.remove_version(lab.load()), "does not have the column version"),
        (lambda lab: f18.raise_meaning(lab.load()), "the meaning 1, and the table has 2"),
        (
            lambda lab: lab.load().transaction().remove_properties(MEANING).commit_transaction(),
            "the table has None",
        ),
    ],
)
def test_the_contract_is_refused_as_a_whole(lab, spoil, reason):
    spoil(lab)
    before = lab.load().metadata_location
    with pytest.raises(Rejected, match=reason):
        do(lab, "contract", CHEAPER)
    assert lab.load().metadata_location == before


# --- between the look and the commit --------------------------------------------------------------


def conflicts(lab: Lab) -> list[str]:
    return [e["reason"] for e in read_journal(lab.journal) if e["step"] == "conflict"]


def test_a_commit_of_rows_does_not_require_a_schema(lab):
    """No snapshot is made by such a change, and a snapshot is all that the commit asks for."""
    act = lambda: f18.add_channel(lab.load())  # noqa: E731
    lab.writer("by-id", "late", at=(PLANNED, act)).perform(CHEAPER)
    assert conflicts(lab) == []
    assert by_order(lab)["a"] | {NEW: None} == by_order(lab)["a"]


def test_at_the_very_end_the_catalog_notices_any_change(lab):
    """The metadata of the commit is built on the version that was just loaded, and replaces it."""
    act = lambda: f18.add_channel(lab.load())  # noqa: E731
    lab.writer("by-id", "late", at=(METADATA, act)).perform(CHEAPER)
    assert conflicts(lab) == ["Table has been updated by another process: lab.orders"]
    assert by_order(lab)["a"][AMOUNT] == 70


def test_whoever_requires_it_is_told(lab):
    act = lambda: f18.add_channel(lab.load())  # noqa: E731
    lab.writer("contract", "late", at=(PLANNED, act)).perform(CHEAPER)
    assert len(conflicts(lab)) == 1
    assert "current schema id has changed" in conflicts(lab)[0]
    assert by_order(lab)["a"][AMOUNT] == 70


def test_pinned_is_told_and_gives_up(lab):
    act = lambda: f18.add_channel(lab.load())  # noqa: E731
    with pytest.raises(Rejected, match="built for schema 0"):
        lab.writer("pinned", "late", at=(PLANNED, act)).perform(CHEAPER)
    assert by_order(lab)["a"][AMOUNT] == 100


def test_a_new_meaning_is_only_noticed_if_there_is_a_snapshot_as_well(lab):
    quiet = lambda: f18.raise_meaning(lab.load())  # noqa: E731
    lab.writer("contract", "late", at=(PLANNED, quiet)).perform(CHEAPER)
    assert by_order(lab)["a"][AMOUNT] == 70  # nobody has told it

    lab.load().transaction().set_properties({MEANING: BUILT_FOR}).commit_transaction()
    fenced = lambda: f18.raise_meaning_with_a_fence(lab.load())  # noqa: E731
    with pytest.raises(Rejected, match="meaning"):
        lab.writer("contract", "later", at=(PLANNED, fenced)).perform(change("op-10", "pay", "b"))


# --- partitions -----------------------------------------------------------------------------------


def test_an_old_partition_without_its_column_makes_a_table_that_only_grows(lab):
    """PyIceberg only looks at the partitions of today when the column is removed."""
    partition_by("status")(lab.load())
    do(lab, "lineage", change("op-3", "pay", "a"))
    partition_by(without=("status",))(lab.load())
    with lab.load().update_schema() as schema:
        schema.delete_column("status")
    table = lab.load()
    assert sorted(table.scan().to_arrow()["order_id"].to_pylist()) == ["a", "b"]
    table.append(f18._arrow(table, [f18.contents(table)[0] | {ORDER: "c"}]))
    before = lab.load().metadata_location
    lab.load().delete("order_id = 'c'")  # it is in a file of the new partitions
    with pytest.raises(TypeError):
        lab.load().delete("order_id = 'a'")
    assert lab.load().metadata_location != before
    assert sorted(lab.load().scan().to_arrow()["order_id"].to_pylist()) == ["a", "b"]


def test_files_of_three_specs_are_one_table(lab):
    partition_by("status")(lab.load())
    do(lab, "lineage", change("op-3", "pay", "a"))
    partition_by("order_date", without=("status",))(lab.load())
    do(lab, "lineage", change("op-4", "reprice", "b", 1))
    table = lab.load()
    found = shape(table)
    assert [list(fields) for fields in found["specs"].values()] != []
    assert found["snapshots"][-1]["files_by_spec"] == {1: 1, 2: 1}
    for question in ("status = 'paid'", "order_date = '2026-01-05' and status = 'paid'"):
        assert table.scan(row_filter=question).to_arrow()["order_id"].to_pylist() == ["a"]
    directories = {p.parent.name for p in (lab.inspect().directory / "data").rglob("*.parquet")}
    assert directories == {"data", "status=paid", "order_date=2026-01-05"}


# --- judging --------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("there", "wanted", "fits"),
    [
        ("BIGINT", "BIGINT", True),
        ("INTEGER", "BIGINT", True),
        ("BIGINT", "INTEGER", False),
        ("FLOAT", "DOUBLE", True),
        ("INTEGER", "DOUBLE", False),
        ("DECIMAL(10,2)", "DECIMAL(12,2)", True),
        ("DECIMAL(12,2)", "DECIMAL(10,2)", False),
        ("DECIMAL(10,4)", "DECIMAL(10,2)", False),
        ("DECIMAL(10,2)", "DECIMAL(12,4)", False),
        ("VARCHAR", "BLOB", False),
        ("DATE", "VARCHAR", False),
    ],
)
def test_the_reader_only_widens_what_the_specification_widens(there, wanted, fits):
    assert _fits(there, wanted) is fits


def test_the_judge_reads_the_old_columns_whatever_has_become_of_them(lab):
    before = lab.orders()
    f18.rename_amount(lab.load())
    f18.add_channel(lab.load())
    do(lab, "by-id", change("op-3", "pay", "a"))
    found = lab.inspect()
    assert [row[2] for row in lab.orders()] == [row[2] for row in before]
    assert all(snapshot["readers_agree"] for snapshot in found.snapshots())
    f18.remove_version(lab.load())
    assert {row[-1] for row in lab.orders()} != {None}  # the files still have it


ROW = {ORDER: "a", AMOUNT: 1}


@pytest.mark.parametrize(
    ("end", "outcome"),
    [
        ({"code": 0, "found": [ROW]}, "right"),
        ({"code": 0, "found": []}, "wrong"),
        ({"code": 0, "found": [ROW, ROW]}, "wrong"),
        ({"code": 5, "found": []}, "rejected"),
        ({"code": 5, "found": [ROW]}, "wrong"),
        ({"code": 1, "found": [], "untouched": True}, "failed"),
        ({"code": 1, "found": [], "untouched": False}, "wrong"),
        ({"code": 1, "found": [ROW], "untouched": True}, "wrong"),
    ],
)
def test_what_a_program_says_is_compared_with_the_table(tmp_path, end, outcome):
    stage = Stage("judge", "by-id", "sqlite", tmp_path / "root", {})
    assert f18._outcome(stage, end, [ROW], []) == outcome
    assert stage.problems == []
    assert f18._outcome(stage, {"code": -9, "found": [ROW]}, [ROW], []) == "wrong"
    assert stage.problems  # nobody expected that


def test_rows_are_the_same_in_any_order_and_not_if_one_is_there_twice():
    other = {AMOUNT: 2, ORDER: "b"}
    assert same([ROW, other], [dict(reversed(other.items())), ROW])
    assert not same([ROW], [ROW, ROW])
    assert not same([ROW], [ROW | {NEW: None}])
    found = differing([ROW, other], [ROW, other | {AMOUNT: 3}])
    assert (found["expected"], found["observed"], found["not_as_meant"]) == (2, 2, 1)
    assert found["example"] == {"observed": {"1": "b", "3": "3"}, "meant": {"1": "b", "3": "2"}}


def test_reasons_do_not_say_where_the_lab_was_run():
    output = "Traceback\n  File x\nFileNotFoundError: file:///home/somebody/secret/file.parquet\n"
    assert f18._reason(output) == "FileNotFoundError: "
    assert f18._reason("") is None


def test_the_shape_of_a_table_has_no_place_either(lab):
    f18.add_channel(lab.load())
    partition_by("order_date")(lab.load())
    do(lab, "by-id", CHEAPER)
    text = json.dumps(shape(lab.load()))
    assert str(lab.directory) not in text and "file:" not in text
    found = json.loads(text)
    # PyIceberg replaces rows with two snapshots in one commit.
    assert (found["schema"], found["spec"], len(found["snapshots"])) == (1, 1, 4)
    assert found["snapshots"][-1]["schema"] == 1
    assert found["specs"]["1"] == [{"column": 4, "name": "order_date", "how": "identity"}]


def test_every_trial_has_something_that_does_it():
    assert set(f18.ATTEMPTS) == set(CHANGED)
    assert set(f18.TURNS) == set(WRITTEN)
    assert set(f18.PARTITION_TURNS) == set(PARTITIONED)
    assert {r for trial in READ.values() for r in trial.expected} == set(f18._READERS)
    assert set(LATER) == {"went-back", "expired", "cleaned"}


def test_a_refuted_hypothesis_is_still_there():
    trials = [CHANGED, READ, WRITTEN, PARTITIONED, LATER]
    refuted = [
        (name, strategy, trial.expected[strategy], instead)
        for family in trials
        for name, trial in family.items()
        for strategy, instead in trial.refuted.items()
    ]
    assert len(refuted) == 6
    assert all(expected != instead for _, _, expected, instead in refuted)
    assert sum(len(trial.expected) for family in trials for trial in family.values()) == 114
