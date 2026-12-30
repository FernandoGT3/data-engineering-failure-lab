"""A second reading of the metadata of Iceberg, without PyIceberg. Hypotheses first.

Until now, PyIceberg wrote the tables, said which files belong to them, and was judged by that. A
mistake that it makes twice would have gone unnoticed.

Three ways were compared before anything was written:

* the extension ``iceberg`` of DuckDB. It is not part of the package, and would be loaded as a
  binary from the network when it is first used, outside of what ``uv.lock`` pins. It answers
  queries, and says neither what is missing nor what nobody refers to,
* ``fastavro`` for the manifests, a new dependency for two small kinds of files,
* reading them directly. The specification is public, the metadata is JSON, and an Avro file brings
  its own schema. The few types that manifests use fit on one page.

The last one was chosen. DuckDB, which is there already, reads the rows by the numbers of the
columns.

It supports what this lab writes, and refuses everything else, because an answer that ignores what
it does not understand looks like an answer: format 2, data files in Parquet, copy-on-write, flat
columns, the main branch, and partitions made from whole columns.
"""

import hashlib
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta
from functools import cached_property
from pathlib import Path

import duckdb

from failure_lab.lakehouse.avro import Damaged, Unsupported, read

EPOCH = date(1970, 1, 1)
# What format 2 has, and this lab uses. Anything else may change the meaning of the rest.
TABLE_KEYS = {
    *("format-version", "table-uuid", "location", "last-sequence-number", "last-updated-ms"),
    *("last-column-id", "schemas", "current-schema-id", "partition-specs", "default-spec-id"),
    *("last-partition-id", "properties", "current-snapshot-id", "snapshots", "snapshot-log"),
    *("metadata-log", "sort-orders", "default-sort-order-id", "refs"),
}
EMPTY_KEYS = {"statistics", "partition-statistics"}  # files that this reader would not count
SNAPSHOT_KEYS = {
    *("snapshot-id", "parent-snapshot-id", "sequence-number", "timestamp-ms", "manifest-list"),
    *("summary", "schema-id"),
}
FIELD_KEYS = {"id", "name", "type", "required", "doc"}
TYPES = {
    "boolean": "BOOLEAN",
    "int": "INTEGER",
    "long": "BIGINT",
    "float": "FLOAT",
    "double": "DOUBLE",
    "date": "DATE",
    "string": "VARCHAR",
    "binary": "BLOB",
}


@dataclass(frozen=True)
class Column:
    number: int
    name: str
    type: str
    required: bool


@dataclass(frozen=True)
class DataFile:
    path: str
    spec: int
    partition: tuple
    rows: int
    bytes: int


@dataclass(frozen=True)
class Snapshot:
    id: str
    parent: str | None
    sequence: int
    at_ms: int
    operation: str
    schema: int
    manifest_list: str
    summary: dict


class Reading:
    """One version of a table. Everything comes from its files, and nothing from a library."""

    def __init__(self, location: str) -> None:
        self._path = local(location)
        found = json.loads(self._path.read_text())
        if found["format-version"] != 2:
            raise Unsupported(f"format {found['format-version']}")
        _only(found, TABLE_KEYS | EMPTY_KEYS, "the table")
        if full := sorted(key for key in EMPTY_KEYS if found.get(key)):
            raise Unsupported(f"files for {', '.join(full)}")
        self._found = found
        self.root = local(found["location"])
        self.uuid: str = found["table-uuid"]
        self.properties: dict[str, str] = found.get("properties", {})
        self.current = _identity(found.get("current-snapshot-id"))
        self.schema: int = found["current-schema-id"]
        self.schemas = {s["schema-id"]: tuple(map(_column, s["fields"])) for s in found["schemas"]}
        self.spec: int = found["default-spec-id"]
        self.specs = {s["spec-id"]: s["fields"] for s in found["partition-specs"]}
        self.snapshots = {s.id: s for s in map(self._snapshot, found.get("snapshots", []))}
        refs = found.get("refs", {})
        if other := sorted(k for k, ref in refs.items() if ref["type"] != "tag" and k != "main"):
            raise Unsupported(f"the branch {', '.join(other)}")
        if self.current and _identity(refs.get("main", {}).get("snapshot-id")) != self.current:
            raise Damaged("the main branch is not at the current snapshot")
        self._rows: dict[tuple[str, int], list[tuple]] = {}
        self._db = duckdb.connect(config={"threads": 1})

    def _snapshot(self, found: dict) -> Snapshot:
        _only(found, SNAPSHOT_KEYS, "a snapshot")
        return Snapshot(
            _identity(found["snapshot-id"]),
            _identity(found.get("parent-snapshot-id")),
            found["sequence-number"],
            found["timestamp-ms"],
            found["summary"]["operation"],
            found["schema-id"],
            self._key(found["manifest-list"]),
            found["summary"],
        )

    def _key(self, location: str) -> str:
        """Without the place where the lab was run."""
        path = local(location)
        if not path.is_relative_to(self.root):
            raise Unsupported("a file outside of the directory of the table")
        return path.relative_to(self.root).as_posix()

    @property
    def ancestors(self) -> list[str]:
        """The current snapshot and those it is built on, as far as they are there."""
        chain, at = [], self.current
        while at in self.snapshots:
            if at in chain:
                raise Damaged("a snapshot is its own ancestor")
            chain.append(at)
            at = self.snapshots[at].parent
        return chain

    @property
    def versions(self) -> list[str]:
        log = [self._key(entry["metadata-file"]) for entry in self._found.get("metadata-log", [])]
        return [*log, self._key(self._path.as_posix())]

    # --- manifests

    @cached_property
    def manifests(self) -> dict[str, dict[str, dict] | None]:
        """By snapshot, what its list says about each manifest. None if the list is gone."""
        return {i: self._list(snapshot) for i, snapshot in self.snapshots.items()}

    def _list(self, snapshot: Snapshot) -> dict[str, dict] | None:
        path = self.root / snapshot.manifest_list
        if not path.exists():
            return None
        found = {}
        for entry in read(path)[1]:
            if entry["content"] != 0:
                raise Unsupported("files that say which rows are deleted")
            if entry["partition_spec_id"] not in self.specs:
                raise Damaged("a manifest has partitions that the table does not know")
            found[self._key(entry["manifest_path"])] = entry
        return found

    @cached_property
    def _contents(self) -> dict[str, list[tuple[int, DataFile]] | None]:
        """By manifest, its files, each with its status. None if it is gone."""
        everything = {
            key: e for found in self.manifests.values() if found for key, e in found.items()
        }
        return {key: self._manifest(key, entry) for key, entry in everything.items()}

    def _manifest(self, key: str, entry: dict) -> list[tuple[int, DataFile]] | None:
        path, spec = self.root / key, entry["partition_spec_id"]
        if not path.exists():
            return None
        header, records = read(path)
        if (header.get("format-version"), header.get("content", "data")) != ("2", "data"):
            raise Unsupported("a manifest that is not for data files of format 2")
        if int(header["partition-spec-id"]) != spec:
            raise Damaged("a manifest and the list disagree about its partitions")
        return [
            (record["status"], self._data_file(record["data_file"], spec)) for record in records
        ]

    def _data_file(self, found: dict, spec: int) -> DataFile:
        if found["content"] != 0 or found.get("equality_ids"):
            raise Unsupported("files that say which rows are deleted")
        if found["file_format"].upper() != "PARQUET":
            raise Unsupported(f"data in {found['file_format']}")
        if found.get("key_metadata"):
            raise Unsupported("encrypted files")
        fields = self.specs[spec]
        if strange := {field["transform"] for field in fields} - {"identity"}:
            raise Unsupported(f"partitions by {', '.join(sorted(strange))}")
        return DataFile(
            self._key(found["file_path"]),
            spec,
            tuple(found["partition"].values()),
            found["record_count"],
            found["file_size_in_bytes"],
        )

    @cached_property
    def files(self) -> dict[str, dict[str, DataFile] | None]:
        """By snapshot, the data files that it consists of. None if nobody can say that any more."""
        return {i: self._files(found) for i, found in self.manifests.items()}

    def _files(self, manifests: dict[str, dict] | None) -> dict[str, DataFile] | None:
        if manifests is None or any(self._contents[key] is None for key in manifests):
            return None
        files = {}
        for key in manifests:
            for status, file in self._contents[key]:
                if status == 2:  # was in the snapshot before, and is not in this one
                    continue
                if file.path in files:
                    raise Damaged("a data file is there twice")
                files[file.path] = file
        return files

    def files_of(self, snapshot: str) -> set[str]:
        """Everything that a reader of this snapshot needs, except the metadata itself."""
        found = {self.snapshots[snapshot].manifest_list, *(self.manifests[snapshot] or {})}
        return found | (self.files[snapshot] or {}).keys()

    # --- storage

    @cached_property
    def known(self) -> set[str]:
        """Everything that the metadata names, as far as it can still be followed."""
        known = {*self.versions, *(s.manifest_list for s in self.snapshots.values())}
        for key, content in self._contents.items():
            known |= {key, *(file.path for status, file in content or () if status != 2)}
        return known

    @cached_property
    def _there(self) -> set[str]:
        return {p.relative_to(self.root).as_posix() for p in self.root.rglob("*") if p.is_file()}

    @property
    def missing(self) -> list[str]:
        return sorted(self.known - self._there)

    @property
    def unreferenced(self) -> list[str]:
        return sorted(self._there - self.known)

    # --- rows

    def rows(self, snapshot: str, schema: int | None = None) -> list[tuple] | None:
        """With the columns that the snapshot had, or those of a schema. None if files are gone."""
        files = self.files[snapshot]
        if files is None or not files.keys() <= self._there:
            return None
        number = self.snapshots[snapshot].schema if schema is None else schema
        return sorted((row for f in files.values() for row in self._of(f, number)), key=repr)

    def _of(self, file: DataFile, schema: int) -> list[tuple]:
        if (file.path, schema) not in self._rows:
            self._rows[file.path, schema] = self._read(file, self.schemas[schema])
        return self._rows[file.path, schema]

    def _read(self, file: DataFile, columns: Iterable[Column]) -> list[tuple]:
        """By the numbers of the columns, whatever they are called in the file."""
        there, columns = self._types(file), list(columns)
        if not there.keys() & {column.number for column in columns}:
            raise Unsupported("a file without the numbers of its columns")
        constants = {}
        for column in columns:
            if column.number in there:
                continue
            # The specification: a column that is not in the file has the value of its partition.
            constants[column.number] = self._partition(file).get(column.number)
            if column.required and constants[column.number] is None:
                raise Damaged(f"{column.name} is not in a file, and must not be empty")
        wanted = [column for column in columns if column.number in there]
        for column in wanted:
            if not _fits(there[column.number], column.type):  # DuckDB would convert it, and round
                raise Damaged(
                    f"{column.name} is {column.type}, and {there[column.number]} in a file"
                )
        shape = ", ".join(
            f"{c.number}: {{name: 'c{c.number}', type: '{c.type}', default_value: NULL}}"
            for c in wanted
        )
        values = [f"c{column.number}" if column in wanted else "?" for column in columns]
        given = [constants[column.number] for column in columns if column not in wanted]
        return self._db.execute(
            f"select {', '.join(values)} from read_parquet(?, hive_partitioning = false, "
            f"schema = map {{{shape}}})",
            [*given, str(self.root / file.path)],
        ).fetchall()

    def _types(self, file: DataFile) -> dict[int, str]:
        """What the file says about its columns, by their numbers."""
        found = self._db.execute(
            "select field_id, duckdb_type from parquet_schema(?) where num_children is null",
            [str(self.root / file.path)],
        ).fetchall()
        return {number: kind for number, kind in found if number is not None}

    def _partition(self, file: DataFile) -> dict[int, object]:
        """The value for each column that the partitions are made from."""
        types = {c.number: c.type for columns in self.schemas.values() for c in columns}
        return {
            field["source-id"]: _from_manifest(value, types[field["source-id"]])
            for field, value in zip(self.specs[file.spec], file.partition, strict=True)
        }

    # --- does it make sense in itself?

    @cached_property
    def contradictions(self) -> dict[str, list[str]]:
        """Where the metadata says something about a file that the file itself denies.

        ``partitions``: the rows are not those of the partition. ``counts``: numbers or sizes.
        """
        found: dict[str, list[str]] = {"partitions": [], "counts": []}
        for key, entry in {
            k: e for m in self.manifests.values() if m for k, e in m.items()
        }.items():
            content = self._contents[key]
            if content is None:
                continue
            if (self.root / key).stat().st_size != entry["manifest_length"]:
                found["counts"].append(f"{key}: another size than the list says")
            for status, word in enumerate(("existing", "added", "deleted")):
                files = [file for s, file in content if s == status]
                said = entry[f"{word}_files_count"], entry[f"{word}_rows_count"]
                if said != (len(files), sum(file.rows for file in files)):
                    found["counts"].append(f"{key}: another number of files or rows than it has")
        for file in {
            f.path: f for files in self.files.values() for f in (files or {}).values()
        }.values():
            if file.path in self._there:
                self._look_into(file, found)
        return {key: sorted(set(what)) for key, what in found.items()}

    def _look_into(self, file: DataFile, found: dict[str, list[str]]) -> None:
        path, there = self.root / file.path, self._types(file)
        rows = self._db.execute("select num_rows from parquet_file_metadata(?)", [str(path)])
        if (rows.fetchone()[0], path.stat().st_size) != (file.rows, file.bytes):
            found["counts"].append(f"{file.path}: another size than the manifest says")
        known = {c.number: c for columns in self.schemas.values() for c in columns}
        for number, value in self._partition(file).items():
            if number not in there:
                # What this lab writes always has the column. So the value was made for another one.
                if value is not None:
                    found["partitions"].append(f"{file.path}: a value for a column that it lacks")
                continue
            values = {row[0] for row in self._read(file, [known[number]])}
            if values - {value}:
                found["partitions"].append(f"{file.path}: rows of another partition")


def local(location: str) -> Path:
    if "://" in location and not location.startswith("file://"):
        raise Unsupported("storage that is not on this machine")
    return Path(location.removeprefix("file://"))


def digest(rows: list[tuple] | None) -> str | None:
    """The same for the same rows, in any order, each as often as it is there."""
    if rows is None:
        return None
    return hashlib.sha256(repr(sorted(map(repr, rows))).encode()).hexdigest()[:16]


def _only(found: dict, known: set[str], where: str) -> None:
    if strange := sorted(found.keys() - known):
        raise Unsupported(f"{', '.join(strange)} in {where}")


def _identity(value: int | None) -> str | None:
    """As text, because JavaScript cannot hold these numbers. PyIceberg writes -1 for none."""
    return None if value in (None, -1) else str(value)


def _column(found: dict) -> Column:
    _only(found, FIELD_KEYS, "a column")
    return Column(found["id"], found["name"], _type(found["type"]), found["required"])


def _type(name) -> str:
    if isinstance(name, str):
        if name in TYPES:
            return TYPES[name]
        if match := re.fullmatch(r"decimal\((\d+), ?(\d+)\)", name):
            return f"DECIMAL({match[1]},{match[2]})"
    raise Unsupported(f"a column of the type {name if isinstance(name, str) else name['type']}")


def _fits(there: str, wanted: str) -> bool:
    """The specification of format 2 has three ways to make a type wider, and no others."""
    if there == wanted or (there, wanted) in {("INTEGER", "BIGINT"), ("FLOAT", "DOUBLE")}:
        return True
    old, new = (re.fullmatch(r"DECIMAL\((\d+),(\d+)\)", kind) for kind in (there, wanted))
    return bool(old and new) and old[2] == new[2] and int(old[1]) <= int(new[1])


def _from_manifest(value, kind: str):
    return EPOCH + timedelta(days=value) if kind == "DATE" and value is not None else value


# What is done to a table, or to one of the two readings, and where the comparison must show it.
# Hypotheses, like everything else: none of this existed when they were written.
TAMPERED = {
    "another-current-snapshot": "current",
    "another-parent": "snapshots",
    "a-manifest-forgotten": "manifests",
    "a-file-forgotten": "files",
    "a-file-too-many": "files",
    "another-schema": "schema",
    "another-spec": "spec",
    "a-value-changed": "rows",  # in a data file, with the same number of rows
    "a-file-deleted": "missing",
    "a-file-nobody-knows": "unreferenced",
    "a-partition-that-does-not-match": "partitions",
}
# About every table of F15 to F19 and of the contract of memory:
#   * Both readings agree on the current snapshot, the ancestors, the manifests, the files, the
#     schema and partition spec of each, and on the rows of every snapshot whose files are there.
#   * Where an experiment has deleted files that somebody needed, both miss the same ones.
