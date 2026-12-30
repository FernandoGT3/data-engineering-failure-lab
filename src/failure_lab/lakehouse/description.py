"""Writes down what a table consists of at the end of an experiment, for those who look at it later.

It comes from the independent reader, so it needs no library, and also describes a table that has
lost files. It names no place, and contains no rows.
"""

import json
from collections import Counter

from failure_lab.lakehouse.avro import Unsupported
from failure_lab.lakehouse.independent import Reading, local

OPERATION_ID = "failure-lab.operation-id"  # as in memory.py, which needs PyIceberg
OURS = ("failure-lab.", "commit.retry.")  # what this lab writes into tables
KINDS = ("data", "manifest", "manifest-list", "metadata", "other")


def describe(location: str) -> dict:
    """``state``: whether there is anything to describe. Never empty without a reason."""
    if not local(location).exists():
        return {"state": "gone", "reason": "the version that the catalog points to is gone"}
    try:
        table = Reading(location)
        return {"state": "described", **_described(table)}
    except Unsupported as error:
        return {"state": "unsupported", "reason": str(error)}


def _described(table: Reading) -> dict:
    versions, known = _history(table)
    return {
        "schemas": [
            {
                "id": i,
                "columns": [
                    {"id": c.number, "name": c.name, "type": c.type.lower(), "required": c.required}
                    for c in columns
                ],
            }
            for i, columns in table.schemas.items()
        ],
        "schema": table.schema,
        "specs": [
            {
                "id": i,
                "fields": [
                    {"column": f["source-id"], "name": f["name"], "how": f["transform"]}
                    for f in fields
                ],
            }
            for i, fields in table.specs.items()
        ],
        "spec": table.spec,
        "current": table.current,
        "snapshots": _snapshots(table, versions, known),
        "versions": versions,
        "properties": {k: v for k, v in table.properties.items() if k.startswith(OURS)},
        "storage": _storage(table),
    }


def _history(table: Reading) -> tuple[list[dict], dict[str, dict]]:
    """What readers got while the catalog pointed to each version, and every snapshot in them."""
    versions, known = [], {}
    before: set[str] = set()
    for name in table.versions:
        path = table.root / name
        if not path.exists():
            versions.append({"missing": True})
            continue
        found = json.loads(path.read_text())
        there = {str(s["snapshot-id"]): s for s in found.get("snapshots", [])}
        added = [i for i in there if i not in known]
        known |= {i: there[i] for i in added}
        snapshot = found.get("current-snapshot-id")
        versions.append(
            {
                "missing": False,
                "snapshot": None if snapshot in (None, -1) else str(snapshot),
                "schema": found["current-schema-id"],
                "spec": found["default-spec-id"],
                "added": added,
                "expired": len(before - there.keys()),
            }
        )
        before = set(there)
    return versions, known


def _snapshots(table: Reading, versions: list[dict], known: dict[str, dict]) -> list[dict]:
    """Those that the table has, and those that only its older versions still know."""
    seen = {version.get("snapshot") for version in versions}
    complete = not any(version["missing"] for version in versions)
    line, at = set(), table.current
    while at in known:
        line.add(at)
        at = _parent(known[at])
    return [
        {
            "id": i,
            "parent": _parent(found),
            "at_ms": found["timestamp-ms"],
            "operation": found["summary"]["operation"],
            "operation_id": found["summary"].get(OPERATION_ID),
            "marks": {
                k: v
                for k, v in found["summary"].items()
                if k.startswith(OURS) and k != OPERATION_ID
            },
            "schema": found["schema-id"],
            "expired": i not in table.snapshots,
            "current": i == table.current,
            "ancestor": i in line,
            # One commit may add several snapshots. Then only the last one was ever current. If a
            # version is gone, nobody can say so.
            "was_current": True if i in seen else (False if complete else None),
            **_contents(table, i, _parent(found)),
        }
        for i, found in known.items()
    ]


def _parent(snapshot: dict) -> str | None:
    """As it was when the snapshot was made. PyIceberg removes the parent if that expires."""
    found = snapshot.get("parent-snapshot-id")
    return None if found is None else str(found)


def _contents(table: Reading, i: str, parent: str | None) -> dict:
    """The files of a snapshot. None, if it is gone, or if its lists cannot be read any more."""
    files = table.files[i] if i in table.snapshots else None
    if files is None:
        return dict.fromkeys(("files", "files_by_spec", "added", "removed", "rows"))
    # Without the parent, nobody can say what has changed.
    before = {} if parent is None else table.files.get(parent)
    return {
        "files": len(files),
        "files_by_spec": dict(sorted(Counter(file.spec for file in files.values()).items())),
        "added": None if before is None else len(files.keys() - before.keys()),
        "removed": None if before is None else len(before.keys() - files.keys()),
        "rows": sum(file.rows for file in files.values()),
    }


def _storage(table: Reading) -> dict[str, dict[str, int]]:
    """How many files of each kind there are, by what still refers to them."""
    current = table.files_of(table.current) if table.current else set()
    current |= {table.versions[-1]}
    counts = {
        kind: dict.fromkeys(("current", "history", "unreferenced", "missing"), 0) for kind in KINDS
    }
    for name in table.known - set(table.missing):
        counts[_kind(name)]["current" if name in current else "history"] += 1
    for name in table.missing:
        counts[_kind(name)]["missing"] += 1
    for name in table.unreferenced:
        counts[_kind(name)]["unreferenced"] += 1
    return {kind: found for kind, found in counts.items() if kind != "other" or any(found.values())}


def _kind(name: str) -> str:
    if name.endswith(".parquet"):
        return "data"
    if name.endswith(".avro"):
        return "manifest-list" if name.rpartition("/")[2].startswith("snap-") else "manifest"
    return "metadata" if name.endswith(".metadata.json") else "other"
