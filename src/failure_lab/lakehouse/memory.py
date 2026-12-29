"""How a table remembers which operations it has seen, and what a rollback or an expiry does to that

``remember`` says what to write into the commit of an operation. ``recall`` says what the table
knows about it now. Neither asks anything but the table.
"""

import json
from dataclasses import dataclass

from pyiceberg.table import Table
from pyiceberg.table.metadata import TableMetadata
from pyiceberg.table.snapshots import Snapshot, ancestors_of

OPERATION_ID = "failure-lab.operation-id"  # in the summary of a snapshot
THROUGH = "failure-lab.done-through"  # the same, of the last operation. For one producer, in order
LEDGER = "failure-lab.operation."  # a property of the table, one for each operation

# What a ledger says about an operation. Only ``decided`` writes anything but DONE.
DONE = "done"  # in the snapshot that it names
KEPT = "kept"  # in the table, and its snapshot has been expired
DROPPED = "dropped"  # taken back, and not to be repeated
AGAIN = "again"  # taken back, and to be repeated


class Undecided(Exception):
    """The table does not say enough, so nothing was changed."""


@dataclass(frozen=True)
class Known:
    """There is nothing left to do for this operation."""

    snapshot: str | None = None
    dropped: bool = False


def recall(memory: str, table: Table, operation: str) -> Known | None:
    """None if the operation has to be done."""
    metadata = table.metadata
    match memory:
        case "lineage":
            return _named(ancestors(metadata), operation)
        case "any-snapshot":
            return _named(metadata.snapshots, operation)
        case "carried":
            return Known() if operation <= carried(metadata).get(THROUGH, "") else None
        case "ledger":
            return Known() if LEDGER + operation in metadata.properties else None
        case "decided":
            return _decided(metadata, operation)
    raise ValueError(f"unknown memory: {memory}")


def _named(snapshots, operation: str) -> Known | None:
    for snapshot in snapshots:
        if snapshot.summary.additional_properties.get(OPERATION_ID) == operation:
            return Known(str(snapshot.snapshot_id))
    return None


def _decided(metadata: TableMetadata, operation: str) -> Known | None:
    entry = entries(metadata).get(operation)
    if entry is None or entry["state"] == AGAIN:
        return None
    if entry["state"] in (KEPT, DROPPED):
        return Known(dropped=entry["state"] == DROPPED)
    snapshot = int(entry["snapshot"])
    if any(ancestor.snapshot_id == snapshot for ancestor in ancestors(metadata)):
        return Known(entry["snapshot"])
    if metadata.snapshot_by_id(snapshot):
        raise Undecided(f"{operation} was taken back, and nobody has decided what that means")
    raise Undecided(f"the snapshot of {operation} is gone: expired, or taken back before that")


def remember(memory: str, metadata: TableMetadata, operation: str) -> dict[str, str]:
    """For the summary of the new snapshot. ``metadata`` is that of the table before it."""
    properties = {OPERATION_ID: operation}
    if memory == "carried":
        properties[THROUGH] = max(carried(metadata).get(THROUGH, ""), operation)
    return properties


def carried(metadata: TableMetadata) -> dict[str, str]:
    """For everybody who adds a snapshot without being the producer: what it has to carry on.

    Otherwise the mark is only in an ancestor, and gone when that one is expired.
    """
    for snapshot in ancestors(metadata):
        if through := snapshot.summary.additional_properties.get(THROUGH):
            return {THROUGH: through}
    return {}


def in_ledger(staged: TableMetadata, operation: str, state: str = DONE) -> dict[str, str]:
    """For the properties of the table, in the same commit. ``staged`` has the new snapshot."""
    entry = {
        "state": state,
        "snapshot": str(staged.current_snapshot_id),
        "sequence": staged.last_sequence_number,
    }
    return {LEDGER + operation: json.dumps(entry)}


def entries(metadata: TableMetadata) -> dict[str, dict]:
    return {
        name.removeprefix(LEDGER): json.loads(value)
        for name, value in metadata.properties.items()
        if name.startswith(LEDGER)
    }


def ancestors(metadata: TableMetadata) -> list[Snapshot]:
    """The current snapshot and those it is built on, as far as they are still there."""
    current = metadata.current_snapshot_id
    first = None if current is None else metadata.snapshot_by_id(current)
    return list(ancestors_of(first, metadata))
