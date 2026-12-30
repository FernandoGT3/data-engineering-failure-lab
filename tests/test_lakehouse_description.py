"""What is written down about a table at the end of an experiment, and shown in the Explorer."""

import json

import pytest

pytest.importorskip("pyiceberg", reason="needs: uv sync --extra lakehouse")

from failure_lab.lakehouse import recovery
from failure_lab.lakehouse.description import OPERATION_ID, describe
from failure_lab.lakehouse.independent import local
from failure_lab.lakehouse.memory import OPERATION_ID as WRITTEN_BY_THE_LAB
from test_lakehouse_recovery import NO_RETRY, A, B, C, do, litter
from test_lakehouse_tables import Lab, change


@pytest.fixture
def lab(tmp_path) -> Lab:
    lab = Lab(tmp_path, NO_RETRY)
    do(lab, "lineage", A, B)
    return lab


def described(lab: Lab) -> dict:
    found = describe(lab.load().metadata_location)
    assert found.pop("state") == "described"
    return found


def by_operation(found: dict) -> dict:
    return {s["operation_id"]: s for s in found["snapshots"]}


def test_it_finds_operations_by_the_name_that_the_writers_use():
    assert OPERATION_ID == WRITTEN_BY_THE_LAB


def test_each_commit_says_what_readers_got_then(lab):
    found = described(lab)
    first, second = (s["id"] for s in found["snapshots"])
    assert [v["snapshot"] for v in found["versions"]] == [None, first, second]
    assert [v["added"] for v in found["versions"]] == [[], [first], [second]]
    assert found["current"] == second
    assert [(s["files"], s["added"], s["removed"], s["rows"]) for s in found["snapshots"]] == [
        (1, 1, 0, 1),
        (2, 1, 0, 2),
    ]


def test_a_snapshot_that_was_never_current_is_not_one_that_was_taken_back(lab):
    before = lab.load().metadata.current_snapshot_id
    do(lab, "lineage", change("op-4", "reprice", "a", 5))  # two snapshots in one commit
    recovery.plain_rollback(lab.load(), before)
    do(lab, "lineage", C)
    found = described(lab)
    states = [(s["was_current"], s["ancestor"], s["expired"]) for s in found["snapshots"]]
    assert states == [
        (True, True, False),
        (True, True, False),
        (False, False, False),  # never, because the commit went on
        (True, False, False),  # it was, and then the table went back
        (True, True, False),
    ]
    went_back = found["versions"][-2]
    assert went_back["snapshot"] == str(before) and went_back["added"] == []


def test_what_has_expired_is_still_known_but_nothing_is_claimed_about_its_files(lab):
    do(lab, "lineage", C)
    old = by_operation(described(lab))
    recovery.expiry(lab.load(), [int(old[name]["id"]) for name in ("op-1", "op-2")])
    found = described(lab)
    snapshots = by_operation(found)
    assert set(snapshots) == set(old)
    gone = [s for s in found["snapshots"] if s["expired"]]
    assert len(gone) == 2 and found["versions"][-1]["expired"] == 2
    for snapshot in gone:
        assert snapshot["ancestor"] and snapshot["was_current"]
        assert [snapshot[k] for k in ("files", "added", "removed", "rows")] == [None] * 4
    last = snapshots["op-3"]
    # What it added cannot be known without the one before it. Its files can.
    assert (last["files"], last["added"], last["removed"]) == (3, None, None)


def test_a_gap_in_the_versions_is_a_gap_and_not_a_guess(lab):
    before = lab.load().metadata.current_snapshot_id
    do(lab, "lineage", C)
    recovery.plain_rollback(lab.load(), before)
    names = [entry.metadata_file for entry in lab.load().metadata.metadata_log]
    local(names[-1]).unlink()  # the version in which C was current
    found = described(lab)
    assert [v["missing"] for v in found["versions"]] == [False, False, False, True, False]
    assert by_operation(found)["op-3"]["was_current"] is None
    assert by_operation(found)["op-2"]["was_current"] is True
    assert found["storage"]["metadata"]["missing"] == 1


def test_changes_of_columns_and_partitions_are_commits_without_a_snapshot(lab):
    with lab.load().update_schema() as schema:
        schema.rename_column("amount_cents", "cents")
    with lab.load().update_spec() as spec:
        spec.add_identity("status")
    do(lab, "lineage", C)
    found = described(lab)
    assert [(v["schema"], v["spec"], len(v["added"])) for v in found["versions"][-3:]] == [
        (1, 0, 0),
        (1, 1, 0),
        (1, 1, 1),
    ]
    names = [{c["id"]: c["name"] for c in schema["columns"]}[3] for schema in found["schemas"]]
    assert names == ["amount_cents", "cents"]
    assert found["specs"][1]["fields"] == [{"column": 2, "name": "status", "how": "identity"}]
    assert by_operation(found)["op-3"]["files_by_spec"] == {0: 2, 1: 1}


def test_files_are_counted_by_what_still_refers_to_them(lab):
    litter(lab)
    first, second = described(lab)["snapshots"]
    before = described(lab)["storage"]
    assert before["data"] == {"current": 2, "history": 0, "unreferenced": 1, "missing": 0}
    assert before["manifest-list"]["current"] == 1 and before["manifest-list"]["history"] == 1
    file = next(iter(lab.load().scan().plan_files())).file.file_path
    local(file).unlink()
    after = described(lab)["storage"]
    assert after["data"]["missing"] == 1 and after["data"]["current"] == 1
    assert first["id"] != second["id"]


def test_what_the_table_remembers_is_kept_and_nothing_else_of_its_properties(lab):
    with lab.load().transaction() as transaction:
        transaction.set_properties({"failure-lab.memory": "carried/1", "owner": "somebody"})
    assert described(lab)["properties"] == {**NO_RETRY, "failure-lab.memory": "carried/1"}


def test_a_table_that_cannot_be_opened_or_understood_is_not_described(lab):
    location = lab.load().metadata_location
    path = local(location)
    found = json.loads(path.read_text())
    path.write_text(json.dumps(found | {"format-version": 3}))
    assert describe(location) == {"state": "unsupported", "reason": "format 3"}
    path.unlink()
    assert describe(location)["state"] == "gone"


def test_a_description_names_no_place_and_contains_no_rows(lab):
    text = json.dumps(described(lab))
    assert str(lab.directory) not in text and "file:" not in text and "2026-01" not in text
