"""Two readings of one table, PyIceberg's and our own, and where they differ.

Each is brought into the same form, by code of its own. None is taken for the truth: a difference
says that one of them is wrong, and not which one. The strategies do not know any of this.
"""

import json
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from pyiceberg.manifest import ManifestContent
from pyiceberg.table import StaticTable
from pyiceberg.table.snapshots import ancestors_of

from failure_lab.lakehouse.avro import Unsupported
from failure_lab.lakehouse.independent import Reading, digest

FAILED = "cannot be read"


def by_the_reader(location: str) -> dict:
    found = Reading(location)
    return {
        "current": {"snapshot": found.current, "ancestors": found.ancestors},
        "schema": {
            "current": found.schema,
            **{
                str(i): [(c.number, c.name, c.required) for c in s]
                for i, s in found.schemas.items()
            },
        },
        "spec": {
            "current": found.spec,
            **{
                str(i): [(f["source-id"], f["field-id"], f["name"], f["transform"]) for f in fields]
                for i, fields in found.specs.items()
            },
        },
        "snapshots": {
            i: (s.parent, s.sequence, s.at_ms, s.operation, s.schema)
            for i, s in found.snapshots.items()
        },
        "manifests": {
            i: None
            if manifests is None
            else sorted((key, entry["partition_spec_id"]) for key, entry in manifests.items())
            for i, manifests in found.manifests.items()
        },
        "files": {
            i: None
            if files is None
            else sorted((f.path, f.spec, f.partition, f.rows, f.bytes) for f in files.values())
            for i, files in found.files.items()
        },
        "rows": {i: _digest(lambda i=i: found.rows(i)) for i in found.snapshots}
        | (
            {"today": _digest(lambda: found.rows(found.current, found.schema))}
            if found.current
            else {}
        ),
        "missing": found.missing,
        "unreferenced": found.unreferenced,
        # What PyIceberg does not check. It writes these numbers, and believes them.
        **found.contradictions,
    }


def by_pyiceberg(location: str) -> dict:
    table = StaticTable.from_metadata(location)
    metadata, root = table.metadata, _local(table.location())

    def key(where: str) -> str:
        return _local(where).relative_to(root).as_posix()

    manifests: dict[str, list | None] = {}
    files: dict[str, list | None] = {}
    known = {key(location), *(key(entry.metadata_file) for entry in metadata.metadata_log)}
    for snapshot in metadata.snapshots:
        i = str(snapshot.snapshot_id)
        manifests[i] = files[i] = None
        known.add(key(snapshot.manifest_list))
        if not _local(snapshot.manifest_list).exists():
            continue
        found = snapshot.manifests(table.io)
        if any(manifest.content != ManifestContent.DATA for manifest in found):
            raise Unsupported("files that say which rows are deleted")
        manifests[i] = sorted((key(m.manifest_path), m.partition_spec_id) for m in found)
        mine: list | None = []
        for manifest in found:
            known.add(key(manifest.manifest_path))
            if not _local(manifest.manifest_path).exists():
                mine = None
                continue
            entries = manifest.fetch_manifest_entry(table.io, discard_deleted=True)
            data = [(entry.data_file, manifest.partition_spec_id) for entry in entries]
            known |= {key(file.file_path) for file, _ in data}
            if mine is not None:
                mine += [
                    (
                        key(file.file_path),
                        spec,
                        tuple(file.partition[n] for n in range(len(file.partition))),
                        file.record_count,
                        file.file_size_in_bytes,
                    )
                    for file, spec in data
                ]
        files[i] = None if mine is None else sorted(mine)
    there = {path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file()}

    def rows(i: str, scan) -> str | None:
        if files[i] is None or any(path not in there for path, *_ in files[i]):
            return None
        return _digest(lambda: [tuple(row.values()) for row in scan().to_arrow().to_pylist()])

    current = metadata.current_snapshot()
    now = None if current is None else str(current.snapshot_id)
    return {
        "current": {
            "snapshot": now,
            "ancestors": [str(s.snapshot_id) for s in ancestors_of(current, metadata)],
        },
        "schema": {
            "current": metadata.current_schema_id,
            **{
                str(s.schema_id): [(f.field_id, f.name, f.required) for f in s.fields]
                for s in metadata.schemas
            },
        },
        "spec": {
            "current": metadata.default_spec_id,
            **{
                str(s.spec_id): [
                    (f.source_id, f.field_id, f.name, str(f.transform)) for f in s.fields
                ]
                for s in metadata.partition_specs
            },
        },
        "snapshots": {
            str(s.snapshot_id): (
                None if s.parent_snapshot_id is None else str(s.parent_snapshot_id),
                s.sequence_number,
                s.timestamp_ms,
                s.summary.operation.value,
                s.schema_id,
            )
            for s in metadata.snapshots
        },
        "manifests": manifests,
        "files": files,
        "rows": {i: rows(i, lambda i=i: table.scan(snapshot_id=int(i))) for i in files}
        | ({"today": rows(now, table.scan)} if now else {}),
        "missing": sorted(known - there),
        "unreferenced": sorted(there - known),
        "partitions": [],
        "counts": [],
    }


def _digest(read: Callable[[], list[tuple] | None]) -> str | None:
    """None if files are gone. If the rows cannot be read, that is something to compare as well."""
    try:
        return digest(read())
    except Unsupported:
        raise
    except Exception:
        return FAILED


def differences(library: dict, reader: dict) -> list[dict]:
    """By aspect, and within it by snapshot, schema or file."""
    found = []
    for aspect in library:
        one, other = library[aspect], reader[aspect]
        if isinstance(one, list):  # of files
            for file in sorted(set(one) ^ set(other)):
                found.append(_difference(aspect, file, file in one, file in other))
            continue
        for key in sorted(one.keys() | other.keys()):
            if one.get(key) != other.get(key):
                found.append(_difference(aspect, key, one.get(key), other.get(key)))
    return found


def _difference(aspect: str, where: str, library, reader) -> dict:
    return {"aspect": aspect, "where": where, "pyiceberg": library, "independent": reader}


def second_reading(location: str) -> dict:
    """Whether both agree, about how much, and where not. None if there was nothing to compare."""
    if not _local(location).exists():
        return {"agree": None, "because": "the version that the catalog points to is gone"}
    try:
        reader = by_the_reader(location)
    except Unsupported as error:
        return {"agree": None, "because": f"not supported: {error}"}
    found = differences(by_pyiceberg(location), reader)
    paths = {path for files in reader["files"].values() for path, *_ in files or ()}
    return {
        "agree": not found,
        "differences": found,
        "compared": {
            "snapshots": len(reader["snapshots"]),
            "data_files": len(paths),
            "contents": sum(rows not in (None, FAILED) for rows in reader["rows"].values()),
        },
    }


def problems_of(reading: dict, expected: Iterable[str] = (), unreadable: bool = False) -> list[str]:
    """What is wrong with an experiment. ``expected``: the aspects that it wanted to break.

    ``unreadable``: why it knows by itself that there is nothing to compare.
    """
    if unreadable:
        return [] if reading["agree"] is None else ["the table can be opened after all"]
    if reading["agree"] is None:
        return [f"no second reading: {reading['because']}"]
    aspects = {difference["aspect"] for difference in reading["differences"]}
    if aspects == set(expected):
        return []
    words = [", ".join(sorted(what)) or "nothing" for what in (aspects, set(expected))]
    return [f"the two readings differ about {words[0]}, and not about {words[1]}"]


def verify(directory: Path, jobs: int = 4) -> dict[str, dict]:
    """Reads the tables of earlier experiments again. By experiment. Changes nothing."""
    found = sorted(path.parent for path in directory.glob("**/result.json"))

    def one(experiment: Path) -> dict:
        kept = json.loads((experiment / "result.json").read_text())
        return second_reading(str((experiment / kept["metadata"]).absolute()))

    with ThreadPoolExecutor(jobs) as pool:
        names = [path.relative_to(directory).as_posix() for path in found]
        return dict(zip(names, pool.map(one, found), strict=True))


def _local(location: str) -> Path:
    return Path(location.removeprefix("file://"))
