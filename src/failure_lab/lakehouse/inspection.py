"""Looks at a table from outside: what is in the storage, what is referred to, what readers see.

These are three different things, and most mistakes about lakehouses confuse two of them:

* a file **exists** in the storage,
* a file is **referred to** by a snapshot, the current one or an older one,
* a snapshot is **current**, because the catalog points to a version of the metadata that says so.
"""

import json
from functools import cached_property
from pathlib import Path

import duckdb
from pyiceberg.manifest import ManifestContent
from pyiceberg.table import StaticTable, Table
from pyiceberg.table.snapshots import Snapshot

from failure_lab.lakehouse.catalogs import SCHEMA
from failure_lab.lakehouse.memory import OPERATION_ID
from failure_lab.lakehouse.observed import kind_of
from failure_lab.lakehouse.tables import RELATIONS, digest
from failure_lab.validation import State

FILE_KINDS = ("data", "manifest", "manifest-list", "metadata")
# The columns that the table had at first, by their numbers. They may have other names by now (F18).
TYPES = {"string": "VARCHAR", "long": "BIGINT", "date": "DATE"}
COLUMNS = {field.field_id: (field.name, TYPES[str(field.field_type)]) for field in SCHEMA.fields}
_AS_AT_FIRST = ", ".join(
    f"{number}: {{name: '{name}', type: '{kind}', default_value: NULL}}"
    for number, (name, kind) in COLUMNS.items()
)


class Inspection:
    """One version of a table, found through the file that the catalog pointed to."""

    def __init__(self, metadata_location: str) -> None:
        self.location = metadata_location
        self.table: Table = StaticTable.from_metadata(metadata_location)
        self.directory = Path(self.table.location().removeprefix("file://"))
        self._states: dict[str | None, State] = {}  # files never change, so once is enough

    @cached_property
    def current(self) -> str | None:
        snapshot = self.table.current_snapshot()
        return None if snapshot is None else str(snapshot.snapshot_id)

    @cached_property
    def _files(self) -> dict[str, dict[str, set[str]]]:
        """By snapshot, the names of the files that it consists of."""
        return {str(s.snapshot_id): self._files_of(s) for s in self.table.snapshots()}

    def _files_of(self, snapshot: Snapshot) -> dict[str, set[str]]:
        manifests = snapshot.manifests(self.table.io)
        if any(manifest.content != ManifestContent.DATA for manifest in manifests):
            raise ValueError("there are delete files, which this lab cannot judge")
        return {
            "data": {
                self._name(entry.data_file.file_path)
                for manifest in manifests
                for entry in manifest.fetch_manifest_entry(self.table.io, discard_deleted=True)
            },
            "manifest": {self._name(manifest.manifest_path) for manifest in manifests},
            "manifest-list": {self._name(snapshot.manifest_list)},
        }

    def state(self, snapshot: str | None) -> State:
        """What a report on this snapshot says, read by DuckDB from exactly its files."""
        if snapshot not in self._states:
            # Only this one, for others may have lost their files.
            found = self.table.metadata.snapshot_by_id(int(snapshot)) if snapshot else None
            files = self._files_of(found)["data"] if found else ()
            paths = [str(self.directory / "data" / name) for name in sorted(files)]
            self._states[snapshot] = _state(paths)
        return self._states[snapshot]

    def readers_agree(self, snapshot: str) -> bool:
        """Whether PyIceberg finds the same rows by itself. Neither is taken for the truth."""
        scan = self.table.scan(snapshot_id=int(snapshot))
        names = {field.field_id: field.name for field in scan.projection().fields}
        rows = scan.to_arrow().to_pylist()
        found = [tuple(row.get(names.get(number)) for number in COLUMNS) for row in rows]
        return sorted(found) == sorted(self.state(snapshot)["orders"])

    @cached_property
    def versions(self) -> list[dict]:
        """Each version that the catalog has pointed to, and the snapshot that readers saw then."""
        log = [entry.metadata_file for entry in self.table.metadata.metadata_log]
        found = []
        for location in [*log, self.location]:
            # Read as text, and not through the library.
            snapshot = json.loads(Path(location.removeprefix("file://")).read_text()).get(
                "current-snapshot-id"
            )
            seen = None if snapshot in (None, -1) else str(snapshot)
            found.append({"metadata": self._name(location), "snapshot": seen})
        return found

    def snapshots(self) -> list[dict]:
        """The history as the table tells it, oldest first."""
        seen = {version["snapshot"] for version in self.versions}
        log = {str(entry.snapshot_id) for entry in self.table.history()}
        return [self._snapshot(snapshot, seen, log) for snapshot in self.table.snapshots()]

    def _snapshot(self, snapshot: Snapshot, seen: set[str], log: set[str]) -> dict:
        identity, parent = str(snapshot.snapshot_id), snapshot.parent_snapshot_id
        files = self._files[identity]["data"]
        before = self._files[str(parent)]["data"] if str(parent) in self._files else set()
        state = self.state(identity)
        properties = snapshot.summary.additional_properties
        return {
            "id": identity,
            "parent": None if parent is None else str(parent),
            "sequence_number": snapshot.sequence_number,
            "at_ms": snapshot.timestamp_ms,
            "operation": snapshot.summary.operation.value,
            "operation_id": properties.get(OPERATION_ID),
            "summary": {k: v for k, v in properties.items() if k != OPERATION_ID},
            "files_added": sorted(files - before),
            "files_no_longer_referred_to": sorted(before - files),
            "files": len(files),
            # One commit may add several snapshots. Then only the last one was ever current.
            "was_current": identity in seen,
            # What the table says about that. Time travel to a moment uses it.
            "in_history": identity in log,
            "state": digest(state),
            "rows": len(state["orders"]),
            "revenue_cents": revenue(state),
            "readers_agree": self.readers_agree(identity),
        }

    def storage(self) -> dict[str, dict]:
        """Each file of the storage once, by what refers to it."""
        there: dict[str, set[str]] = {kind: set() for kind in (*FILE_KINDS, "other")}
        for path in self.directory.rglob("*"):
            if path.is_file():
                there[kind_of(str(path))].add(self._name(str(path)))
        result = {}
        for kind in FILE_KINDS:
            if kind == "metadata":
                current = {self._name(self.location)}
                old = {version["metadata"] for version in self.versions} - current
            else:
                current = self._files[self.current][kind] if self.current else set()
                old = set().union(*(files[kind] for files in self._files.values())) - current
            result[kind] = {
                "current": len(current),
                # Not part of what readers see now, and still needed to look into the past.
                "history": len(old),
                # Perhaps orphans. Perhaps of a writer that is about to commit.
                "unreferenced": sorted(there[kind] - current - old),
                "missing": sorted((current | old) - there[kind]),
            }
        if there["other"]:
            result["other"] = sorted(there["other"])
        return result

    def look(self, label: str) -> dict:
        """What there is, and what of it readers see, at one moment."""
        state = self.state(self.current)
        everything = sorted(map(str, (self.directory / "data").rglob("*.parquet")))
        return {
            "at": label,
            "metadata": self._name(self.location),
            "snapshot": self.current,
            "state": digest(state),
            "rows": len(state["orders"]),
            "revenue_cents": revenue(state),
            # What somebody gets who takes the directory for the table.
            "rows_in_all_files": len(_state(everything)["orders"]),
            "storage": self.storage(),
        }

    def damage(self) -> dict[str, list[str]]:
        """What the metadata offers, and the storage does not have: by snapshot, and older versions.

        Finds nothing twice: without a manifest list, nobody can say which data files are missing.
        """
        found = {}
        for snapshot in self.table.snapshots():
            if missing := self._missing(snapshot):
                found[str(snapshot.snapshot_id)] = sorted(missing)
        log = [entry.metadata_file for entry in self.table.metadata.metadata_log]
        if missing := [self._name(version) for version in log if not _path(version).exists()]:
            found["log of versions"] = missing
        return found

    def _missing(self, snapshot: Snapshot) -> set[str]:
        if not _path(snapshot.manifest_list).exists():
            return {self._name(snapshot.manifest_list)}
        missing = set()
        for manifest in snapshot.manifests(self.table.io):
            if not _path(manifest.manifest_path).exists():
                missing.add(self._name(manifest.manifest_path))
                continue
            for entry in manifest.fetch_manifest_entry(self.table.io, discard_deleted=True):
                if not _path(entry.data_file.file_path).exists():
                    missing.add(self._name(entry.data_file.file_path))
        return missing

    def _name(self, location: str) -> str:
        """Below ``data`` or ``metadata``. The rest would say on whose machine the lab was run.

        With the directories of the partitions, because the same name may be in several of them.
        """
        path = _path(location)
        if not path.is_relative_to(self.directory):
            return f"elsewhere/{path.name}"
        return "/".join(path.relative_to(self.directory).parts[1:]) or path.name


def revenue(state: State) -> int:
    return sum(row[2] for row in state["daily_revenue"])


def rows_of(files: list[str]) -> list[tuple]:
    return _state(files)["orders"]


def _path(location: str) -> Path:
    return Path(location.removeprefix("file://"))


def _state(files: list[str]) -> State:
    if not files:
        return {name: [] for name in RELATIONS}
    with duckdb.connect(config={"threads": 1}) as db:  # a few rows, and many experiments at once
        numbered = db.execute(
            "select count(distinct file_name) from parquet_schema($1) where field_id is not null",
            [files],
        ).fetchone()
        if numbered != (len(set(files)),):  # it would look as if all of its columns were empty
            raise ValueError("there is a file without the numbers of its columns")
        db.execute(
            "create table orders as select * from read_parquet($1, hive_partitioning = false, "
            f"schema = map {{{_AS_AT_FIRST}}})",
            [files],
        )
        return {
            "orders": db.execute("select * from orders order by all").fetchall(),
            "daily_revenue": db.execute(
                """select order_date, count(*), sum(amount_cents)::bigint from orders
                   where status = 'paid' group by all order by all"""
            ).fetchall(),
        }
