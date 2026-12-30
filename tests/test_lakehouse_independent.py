"""The second way to read a table, and whether it would notice if the first one were wrong."""

import json
import subprocess
import sys
from datetime import date
from pathlib import Path

import pytest

pytest.importorskip("pyiceberg", reason="needs: uv sync --extra lakehouse")

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg import manifest
from pyiceberg.table import TableProperties
from pyiceberg.transforms import DayTransform
from pyiceberg.typedef import Record
from pyiceberg.types import ListType, StringType, TimestampType

from failure_lab.lakehouse import recovery
from failure_lab.lakehouse.avro import Damaged, Unsupported
from failure_lab.lakehouse.catalogs import SCHEMA
from failure_lab.lakehouse.cli import main as cli
from failure_lab.lakehouse.crosscheck import (
    by_pyiceberg,
    by_the_reader,
    differences,
    problems_of,
    second_reading,
)
from failure_lab.lakehouse.independent import TAMPERED, Reading
from failure_lab.lakehouse.workload import Action, Operation
from test_lakehouse_recovery import NO_RETRY, A, B, C, do, litter
from test_lakehouse_tables import Lab, change

TWO_DAYS = Operation(
    "op-5",
    (Action("place", "d", 100, "2026-01-06"), Action("place", "e", 100, "2026-01-07")),
)


@pytest.fixture
def lab(tmp_path) -> Lab:
    """Two specs, three schemas, a snapshot that is no ancestor, and one that changes files."""
    lab = Lab(tmp_path, NO_RETRY)
    good = do(lab, "lineage", A)
    do(lab, "lineage", B)
    recovery.plain_rollback(lab.load(), good)
    with lab.load().update_spec() as spec:
        spec.add_identity("order_date")
    with lab.load().update_schema() as schema:
        schema.add_column("channel", StringType())
    do(lab, "lineage", C, change("op-4", "reprice", "a", 5), TWO_DAYS)
    with lab.load().update_schema() as schema:
        schema.rename_column("channel", "source")
    return lab


def location(lab: Lab) -> str:
    return lab.load().metadata_location


def aspects(lab: Lab) -> set[str]:
    manifest.clear_manifest_cache()
    return {d["aspect"] for d in second_reading(location(lab))["differences"]}


def test_both_agree_about_a_table_with_a_past(lab):
    found = second_reading(location(lab))
    assert found == {
        "agree": True,
        "differences": [],
        "compared": {"snapshots": 6, "data_files": 6, "contents": 7},
    }
    assert problems_of(found) == []
    reading = by_the_reader(location(lab))
    assert len(reading["current"]["ancestors"]) == 5  # not the one that was taken back
    assert {spec for files in reading["files"].values() for _, spec, *_ in files} == {0, 1}
    assert reading["schema"]["current"] == 2


def test_a_table_that_was_never_written_to(tmp_path):
    lab = Lab(tmp_path)
    assert second_reading(location(lab))["agree"] is True
    assert by_the_reader(location(lab))["current"] == {"snapshot": None, "ancestors": []}


def test_it_does_not_use_the_library_that_it_is_compared_with():
    code = (
        "import sys\n"
        "from failure_lab.lakehouse import avro, independent\n"
        "print(sorted(m for m in sys.modules if m.partition('.')[0] in "
        "('pyiceberg', 'pyarrow', 'fastavro', 'sqlalchemy')))"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


def test_no_strategy_and_no_tool_knows_it():
    code = (
        "import sys\n"
        "from failure_lab.lakehouse import follower, maintenance, past, recovery, writer\n"
        "print(sorted(m for m in sys.modules if m.rpartition('.')[2] in "
        "('independent', 'crosscheck', 'avro') and m.startswith('failure_lab')))"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


# --- would it be noticed? -------------------------------------------------------------------------


def edit(lab: Lab, **changes) -> None:
    path = Path(location(lab).removeprefix("file://"))
    found = json.loads(path.read_text())
    for key, new in changes.items():
        found[key.replace("_", "-")] = new(found) if callable(new) else new
    path.write_text(json.dumps(found))


def rewrite_list(lab: Lab, keep) -> None:
    """The manifest list of the current snapshot, at the same place, with other manifests."""
    table = lab.load()
    current = table.current_snapshot()
    manifests = keep(current.manifests(table.io))
    with manifest.write_manifest_list(
        2,
        table.io.new_output(current.manifest_list),
        current.snapshot_id,
        current.parent_snapshot_id,
        current.sequence_number,
        "deflate",
    ) as writer:
        writer.add_manifests(manifests)


def in_the_list(old: manifest.ManifestFile, **changes) -> manifest.ManifestFile:
    """What the list says about a manifest that nobody has touched."""
    names = (
        *("manifest_path", "manifest_length", "partition_spec_id", "content"),
        *("sequence_number", "min_sequence_number", "added_snapshot_id"),
        *("added_files_count", "existing_files_count", "deleted_files_count"),
        *("added_rows_count", "existing_rows_count", "deleted_rows_count"),
        *("partitions", "key_metadata"),
    )
    return manifest.ManifestFile.from_args(**{n: getattr(old, n) for n in names} | changes)


def rewrite_manifest(lab: Lab, keep, partition=None) -> None:
    """The newest manifest with files, and what the list says about it."""
    table = lab.load()
    current = table.current_snapshot()
    found = current.manifests(table.io)
    old = next(m for m in found if m.fetch_manifest_entry(table.io, discard_deleted=True))
    entries = keep(old.fetch_manifest_entry(table.io, discard_deleted=False))
    if partition is not None:
        for entry in entries:
            entry.data_file._data[3] = partition
    with manifest.write_manifest(
        2,
        table.metadata.specs()[old.partition_spec_id],
        table.schema(),
        table.io.new_output(old.manifest_path),
        old.added_snapshot_id,
        "deflate",
    ) as writer:
        for entry in entries:
            writer.add_entry(entry)
    new = writer.to_manifest_file()
    counts = {
        f"{how}_{what}_count": getattr(new, f"{how}_{what}_count")
        for how in ("added", "existing", "deleted")
        for what in ("files", "rows")
    }
    new = in_the_list(old, manifest_length=new.manifest_length, **counts)
    rewrite_list(lab, lambda _: [new if m.manifest_path == old.manifest_path else m for m in found])


def a_file(lab: Lab) -> Path:
    table = lab.load()
    return Path(next(iter(table.scan().plan_files())).file.file_path.removeprefix("file://"))


def another_value(lab: Lab) -> None:
    path = a_file(lab)
    found = pq.read_table(path)
    at = found.schema.get_field_index("amount_cents")
    more = pa.array([v.as_py() + 1 for v in found["amount_cents"]], pa.int64())
    pq.write_table(found.set_column(at, found.schema.field(at), more), path)


def without_one_file(entries: list) -> list:
    alive = [e for e in entries if e.status != manifest.ManifestEntryStatus.DELETED]
    return [e for e in entries if e is not alive[0]]


def tamper(lab: Lab, how: str) -> None:
    match how:
        case "another-current-snapshot":
            before = lab.load().current_snapshot().parent_snapshot_id
            edit(
                lab,
                current_snapshot_id=before,
                refs={"main": {"snapshot-id": before, "type": "branch"}},
            )
        case "another-parent":
            edit(lab, snapshots=_with_another_parent)
        case "a-manifest-forgotten":
            rewrite_list(lab, lambda manifests: manifests[1:])
        case "a-file-forgotten":
            rewrite_manifest(lab, without_one_file)
        case "a-file-too-many":  # which had been removed
            rewrite_manifest(lab, _with_a_removed_file)
        case "another-schema":
            edit(lab, current_schema_id=0)
        case "another-spec":
            edit(lab, default_spec_id=0)
        case "a-value-changed":
            another_value(lab)
        case "a-file-deleted":
            a_file(lab).unlink()  # of this test
        case "a-file-nobody-knows":
            litter(lab)
        case "a-partition-that-does-not-match":
            rewrite_manifest(lab, lambda entries: entries, Record(1))


def _with_another_parent(metadata: dict) -> list[dict]:
    first, *between, last = metadata["snapshots"]
    return [first, *between, last | {"parent-snapshot-id": first["snapshot-id"]}]


def _with_a_removed_file(entries: list) -> list:
    alive = [e for e in entries if e.status != manifest.ManifestEntryStatus.DELETED]
    more = manifest.ManifestEntry.from_args(
        status=manifest.ManifestEntryStatus.ADDED,
        snapshot_id=alive[0].snapshot_id,
        sequence_number=None,
        data_file=manifest.DataFile.from_args(
            **{
                "content": manifest.DataFileContent.DATA,
                "file_path": alive[0].data_file.file_path.replace("00000-", "99999-"),
                "file_format": "PARQUET",
                "partition": alive[0].data_file.partition,
                "record_count": 1,
                "file_size_in_bytes": 1,
            }
        ),
    )
    return [*entries, more]


@pytest.mark.parametrize("how", [h for h in TAMPERED if h != "a-partition-that-does-not-match"])
@pytest.mark.parametrize("misled", ["library", "reader"])
def test_whichever_is_misled_the_other_one_shows_it(lab, how, misled):
    """One reads the table as it was, and the other one as it is after somebody has changed it."""
    first, second = by_pyiceberg, by_the_reader
    if misled == "library":
        first, second = second, first
    before = first(location(lab))
    tamper(lab, how)
    manifest.clear_manifest_cache()
    after = second(location(lab))
    found = differences(before, after) if misled == "reader" else differences(after, before)
    assert TAMPERED[how] in {d["aspect"] for d in found}
    # Now both see the same again. Only the sizes in the manifests are those of before.
    assert aspects(lab) <= {"counts"}


def test_a_wrong_partition_is_noticed_although_both_read_the_same(lab):
    """The library writes such values, and believes them. So the reader looks at the rows."""
    assert aspects(lab) == set()
    tamper(lab, "a-partition-that-does-not-match")
    assert aspects(lab) == {TAMPERED["a-partition-that-does-not-match"]}
    found = second_reading(location(lab))
    assert "about partitions, and not about nothing" in problems_of(found)[0]
    assert problems_of(found, {"partitions"}) == []
    assert problems_of(found, {"partitions", "rows"})


def test_a_number_of_rows_that_is_not_true_is_noticed(lab):
    path = a_file(lab)
    found = pq.read_table(path)
    pq.write_table(pa.concat_tables([found, found.slice(0, 1)]), path)
    assert aspects(lab) == {"counts"}


def test_a_file_that_was_written_again_is_noticed_although_its_rows_are_the_same(lab):
    path = a_file(lab)
    found, size = pq.read_table(path), path.stat().st_size
    pq.write_table(found, path, compression="none")
    assert path.stat().st_size != size
    assert aspects(lab) == {"counts"}


@pytest.mark.parametrize("what", ["added_files_count", "existing_rows_count"])
def test_numbers_in_the_list_are_not_believed(lab, what):
    """PyIceberg reads the same list, so both say the same, and only the manifest knows better."""
    rewrite_list(lab, lambda found: [in_the_list(m, **{what: 77}) for m in found])
    assert aspects(lab) == {"counts"}


@pytest.mark.parametrize(
    ("change_file", "message"),
    [
        # DuckDB would turn the text into numbers, and nobody would see that the file is wrong.
        (lambda rows, at: rows.set_column(at, *as_text(rows, at)), "amount_cents is BIGINT, and"),
        (lambda rows, at: rows.drop_columns(["version"]), "version is not in a file, and must"),
    ],
)
def test_a_file_that_does_not_fit_the_schema_is_not_read_as_if_it_did(lab, change_file, message):
    path = a_file(lab)
    rows = pq.read_table(path)
    pq.write_table(change_file(rows, rows.schema.get_field_index("amount_cents")), path)
    reading = Reading(location(lab))
    with pytest.raises(Damaged, match=message):
        reading.rows(reading.current)


def as_text(rows: pa.Table, at: int) -> tuple[pa.Field, pa.Array]:
    field = rows.schema.field(at).with_type(pa.string())
    return field, pa.array([str(value) for value in rows.column(at).to_pylist()])


def test_no_comparison_is_no_agreement(lab):
    where = location(lab)
    Path(where.removeprefix("file://")).unlink()
    found = second_reading(where)
    assert found["agree"] is None
    assert problems_of(found) == [f"no second reading: {found['because']}"]
    assert problems_of(found, unreadable="gone") == []
    assert problems_of({"agree": True, "differences": []}, unreadable="gone")


# --- what it was not written for ------------------------------------------------------------------


def refused(where: str, message: str, kind: type = Unsupported) -> None:
    with pytest.raises(kind, match=message):
        by_the_reader(where)
    if kind is Unsupported:
        found = second_reading(where)
        assert found["agree"] is None and "not supported" in found["because"]


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"format_version": 3}, "format 3"),
        ({"format_version": 1}, "format 1"),
        ({"next_row_id": 7}, "next-row-id in the table"),
        ({"statistics": [{"snapshot-id": 1}]}, "files for statistics"),
        ({"snapshots": lambda m: [s | {"key-id": "k"} for s in m["snapshots"]]}, "key-id in a sna"),
        ({"location": "s3://bucket/lab/orders"}, "not on this machine"),
        ({"location": "file:///somewhere/else"}, "outside of the directory"),
        ({"refs": lambda m: m["refs"] | {"audit": m["refs"]["main"]}}, "the branch audit"),
    ],
)
def test_metadata_that_may_mean_more_is_refused(lab, changes, message):
    where = location(lab)  # PyIceberg cannot open some of them
    edit(lab, **changes)
    refused(where, message)


def test_a_list_of_deleted_rows_is_refused_before_it_is_opened(lab):
    """Whatever is in it: taken for data files, its rows would be there instead of gone."""
    deletes = manifest.ManifestContent.DELETES
    rewrite_list(lab, lambda found: [in_the_list(m, content=deletes) for m in found])
    refused(location(lab), "which rows are deleted")


def test_a_data_file_that_is_there_twice_is_a_contradiction(lab):
    gone = manifest.ManifestEntryStatus.DELETED
    rewrite_manifest(lab, lambda es: [*es, next(e for e in es if e.status != gone)])
    refused(location(lab), "there twice", Damaged)


def test_a_main_branch_that_is_elsewhere_is_a_contradiction(lab):
    edit(lab, refs={"main": {"snapshot-id": 1, "type": "branch"}})
    refused(location(lab), "main branch", Damaged)


def test_a_tag_is_no_branch(lab):
    lab.load().manage_snapshots().create_tag(
        lab.load().current_snapshot().snapshot_id, "v"
    ).commit()
    assert second_reading(location(lab))["agree"] is True


@pytest.mark.parametrize("kind", [ListType(100, StringType(), False), TimestampType()])
def test_columns_of_other_types_are_refused(lab, kind):
    with lab.load().update_schema() as schema:
        schema.add_column("more", kind)
    refused(location(lab), "a column of the type")


def test_partitions_that_need_a_calculation_are_refused(lab):
    """A table can have them. To write to it takes a package that is not installed here."""
    with lab.load().update_spec() as spec:
        spec.add_field("order_date", DayTransform(), "day")
    assert second_reading(location(lab))["agree"] is True  # no file has been written with it
    edit(
        lab,
        partition_specs=lambda m: [
            s | {"fields": [f | {"transform": "day"} for f in s["fields"]]}
            for s in m["partition-specs"]
        ],
    )
    refused(location(lab), "partitions by day")


def test_a_file_without_numbers_is_refused(lab):
    """Somebody has written it without Iceberg, and only its names could tell what is what."""
    path = lab.directory / "warehouse" / "lab" / "orders" / "data" / "foreign.parquet"
    found = SCHEMA.as_arrow()
    plain = pa.schema([field.remove_metadata() for field in found])
    row = ("f", "placed", 1, date(2026, 1, 8), 1)
    pq.write_table(pa.Table.from_pylist([dict(zip(plain.names, row, strict=True))], plain), path)
    table = lab.load()
    table.add_files([path.as_uri()])
    refused(location(lab), "without the numbers of its columns")


def test_format_1_is_refused_and_not_misread(tmp_path):
    lab = Lab(tmp_path, {**NO_RETRY, TableProperties.FORMAT_VERSION: "1"})
    do(lab, "lineage", A)
    refused(location(lab), "format 1")


# --- the command ----------------------------------------------------------------------------------


def test_verify_reads_earlier_experiments_and_changes_nothing(tmp_path, capsys):
    root = tmp_path / "evaluation"
    for name in ("one", "two"):
        (root / name).mkdir(parents=True)
        lab = Lab(root / name, NO_RETRY)
        do(lab, "lineage", A)
        inside = Path(location(lab).removeprefix("file://")).relative_to(root / name)
        (root / name / "result.json").write_text(json.dumps({"metadata": str(inside)}))
    before = {p: p.stat().st_mtime_ns for p in root.rglob("*") if p.is_file()}
    assert cli(["verify", str(root)]) == 0
    assert "agree: 2, DIFFER: 0, not compared: 0" in capsys.readouterr().out
    assert before == {p: p.stat().st_mtime_ns for p in root.rglob("*") if p.is_file()}

    (root / "two" / "result.json").write_text(json.dumps({"metadata": "warehouse/gone.json"}))
    assert cli(["verify", str(root)]) == 3
    assert "agree: 1, DIFFER: 0, not compared: 1" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        cli(["verify", str(tmp_path / "nothing")])
