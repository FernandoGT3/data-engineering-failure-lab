"""How a table remembers which operations it has seen, and what a rollback or an expiry does to that

``remember`` says what to write into the commit of an operation. ``recall`` says what the table
knows about it now. ``breaches`` says why that should not be believed. None of them asks anything
but the table. What everybody else has to do for the memory is in ``continuity.py``.
"""

import json
from dataclasses import dataclass

from pyiceberg.table import Table
from pyiceberg.table.metadata import TableMetadata
from pyiceberg.table.snapshots import Snapshot, ancestors_of

OPERATION_ID = "failure-lab.operation-id"  # in the summary of a snapshot
THROUGH = "failure-lab.done-through"  # the same, of the last operation. For one producer, in order
LEDGER = "failure-lab.operation."  # a property of the table, one for each operation
MEMORY = "failure-lab.memory"  # a property: which of them the table has, and whose rules it keeps
CONTRACT = 1  # the version of these rules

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


def declared(memory: str) -> dict[str, str]:
    """For the properties of a table, when it is made or adopted."""
    return {MEMORY: f"{memory}/{CONTRACT}"}


def breaches(memory: str, metadata: TableMetadata) -> list[str]:
    """What speaks against this memory. It can only find what has left a trace in the table.

    The snapshots name their operations, for all memories. So as long as they are there, the memory
    can be compared with them.
    """
    wanted, found = declared(memory)[MEMORY], metadata.properties.get(MEMORY)
    if found is None:
        return ["the table does not say which memory it has"]
    if found != wanted:
        return [f"the table has the memory {found}, and not {wanted}"]
    chain = ancestors(metadata)
    named = {s.summary.additional_properties.get(OPERATION_ID) for s in chain} - {None}
    if memory == "carried":
        mark = carried(metadata).get(THROUGH)
        if chain and mark is None:
            return ["no snapshot says how far its producer had come"]
        if beyond := sorted(operation for operation in named if operation > (mark or "")):
            return [f"{', '.join(beyond)} left a snapshot, and the mark only goes to {mark}"]
        return []
    try:
        states = {operation: entry["state"] for operation, entry in entries(metadata).items()}
    except (ValueError, KeyError, TypeError):
        return ["an entry of the ledger cannot be read"]
    problems = []
    if missing := sorted(named - states.keys()):
        problems.append(f"{', '.join(missing)} left a snapshot, and there is no entry")
    # For ``ledger`` an entry means done, whatever it says. So it must not say anything else.
    readable = {DONE, KEPT} | ({DROPPED, AGAIN} if memory == "decided" else set())
    if strange := sorted(operation for operation, state in states.items() if state not in readable):
        problems.append(
            f"the entry of {', '.join(strange)} says something that is not for {memory}"
        )
    return problems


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


def carried(metadata: TableMetadata, snapshot_id: int | None = None) -> dict[str, str]:
    """For everybody who adds a snapshot without being the producer: what it has to carry on.

    Otherwise the mark is only in an ancestor, and gone when that one is expired.
    """
    for snapshot in ancestors(metadata, snapshot_id):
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


def ancestors(metadata: TableMetadata, snapshot_id: int | None = None) -> list[Snapshot]:
    """The current snapshot, or another one, and those it is built on, as far as they are there."""
    current = snapshot_id or metadata.current_snapshot_id
    first = None if current is None else metadata.snapshot_by_id(current)
    return list(ancestors_of(first, metadata))
