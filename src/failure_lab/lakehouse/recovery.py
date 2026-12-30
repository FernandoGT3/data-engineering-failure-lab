"""Going back and forgetting, with and without a note for those who come later.

The functions named ``plain_`` only call PyIceberg. The others keep to the contract of
``continuity.py``: they do the same in one commit with what a memory has to know afterwards.
"""

import json
from collections.abc import Collection, Mapping

from pyiceberg.table import Table
from pyiceberg.table.metadata import TableMetadata
from pyiceberg.table.update.snapshot import ExpireSnapshots, ManageSnapshots

from failure_lab.lakehouse.catalogs import SCHEMA
from failure_lab.lakehouse.memory import (
    AGAIN,
    DONE,
    DROPPED,
    KEPT,
    LEDGER,
    OPERATION_ID,
    THROUGH,
    ancestors,
    carried,
    declared,
    entries,
)

TAKEN_BACK = "failure-lab.taken-back"  # in the summary of the snapshot that a rollback adds


class DecisionMissing(ValueError):
    """The rollback would take operations back that nobody has decided about."""


class CannotBeSaid(ValueError):
    """The memory of this table has no words for these decisions."""


def plain_rollback(table: Table, snapshot: int) -> None:
    table.manage_snapshots().rollback_to_snapshot(snapshot).commit()


def rollback(table: Table, snapshot: int, decisions: Mapping[str, str]) -> None:
    """Go back, say what is to happen with each operation that this takes back, and leave a mark.

    The mark is a snapshot without files. With it, the current snapshot is one that no writer has
    seen, so whoever has planned on top of ``snapshot`` before is refused.
    """
    target = table.metadata.snapshot_by_id(snapshot)
    if target is None:
        raise ValueError(f"there is no snapshot {snapshot}")
    taken_back = {
        operation: entry
        for operation, entry in entries(table.metadata).items()
        if entry["sequence"] > target.sequence_number and entry["state"] != DROPPED
    }
    behind = _taken_from_the_mark(table.metadata, snapshot)
    if missing := sorted((taken_back.keys() | behind) - decisions.keys()):
        raise DecisionMissing(f"what is to happen with {', '.join(missing)}?")
    if wrong := {word for word in decisions.values() if word not in (AGAIN, DROPPED)}:
        raise ValueError(f"not a decision: {', '.join(sorted(wrong))}")
    mark = _new_mark(table.metadata, snapshot, {i: decisions[i] for i in behind})
    with table.transaction() as transaction:
        ManageSnapshots(transaction).rollback_to_snapshot(snapshot)
        words = {i: decisions[i] for i in sorted(taken_back.keys() | behind)}
        transaction.append(
            SCHEMA.as_arrow().empty_table(),
            snapshot_properties={TAKEN_BACK: json.dumps(words), **mark},
        )
        transaction.set_properties(
            {
                LEDGER + operation: json.dumps(entry | {"state": decisions[operation]})
                for operation, entry in taken_back.items()
            }
        )


def _taken_from_the_mark(metadata: TableMetadata, target: int) -> set[str]:
    """The same for ``carried``, which has no entries: from the names in the snapshots."""
    if not carried(metadata):
        return set()
    reached = carried(metadata, target).get(THROUGH, "")
    named = {s.summary.additional_properties.get(OPERATION_ID) for s in ancestors(metadata)}
    return {operation for operation in named - {None} if operation > reached}


def _new_mark(metadata: TableMetadata, target: int, words: Mapping[str, str]) -> dict[str, str]:
    """``carried`` can only say "all up to here". What is dropped counts as done."""
    mark = carried(metadata, target)
    dropped = [operation for operation, word in words.items() if word == DROPPED]
    if not dropped:
        return mark
    last = max(dropped)
    if early := sorted(i for i, word in words.items() if word == AGAIN and i < last):
        raise CannotBeSaid(f"{', '.join(early)} would be taken for done, because {last} is dropped")
    return {THROUGH: last}


def adopt(table: Table, memory: str, done: Collection[str]) -> None:
    """Gives a table a memory, or a new one. The owner says which operations it contains.

    The table cannot answer that itself. If it could, it would have had a memory.
    """
    with table.transaction() as transaction:
        properties = declared(memory)
        if memory == "carried" and done:
            transaction.append(
                SCHEMA.as_arrow().empty_table(), snapshot_properties={THROUGH: max(done)}
            )
        elif memory != "carried":
            entry = json.dumps({"state": KEPT if memory == "decided" else DONE, "snapshot": None})
            properties |= {LEDGER + operation: entry for operation in done}
        transaction.set_properties(properties)


def all_but_current(table: Table) -> list[int]:
    current = table.metadata.current_snapshot_id
    return [s.snapshot_id for s in table.snapshots() if s.snapshot_id != current]


def plain_expiry(table: Table, snapshots: list[int]) -> None:
    table.maintenance.expire_snapshots().by_ids(snapshots).commit()


def without_the_mark(metadata: TableMetadata, snapshots: Collection[int]) -> list[int]:
    """These, without those that lead to the last mark of ``carried``, if the current one has none.

    The next commit that keeps to the contract has the mark again. Then they can go as well.
    """
    needed = set()
    if carried(metadata):
        for snapshot in ancestors(metadata):
            needed.add(snapshot.snapshot_id)
            if THROUGH in snapshot.summary.additional_properties:
                break
    return [snapshot for snapshot in snapshots if snapshot not in needed]


def expiry(table: Table, snapshots: list[int]) -> None:
    """Expire, and note which of their operations are in effect. Others stay as they are."""
    snapshots = without_the_mark(table.metadata, snapshots)
    if not snapshots:
        return
    in_effect = {str(snapshot.snapshot_id) for snapshot in ancestors(table.metadata)}
    going = {str(snapshot) for snapshot in snapshots}
    kept = {
        LEDGER + operation: json.dumps(entry | {"state": KEPT})
        for operation, entry in entries(table.metadata).items()
        if entry["state"] == "done" and entry["snapshot"] in going & in_effect
    }
    with table.transaction() as transaction:
        if kept:
            transaction.set_properties(kept)
        ExpireSnapshots(transaction).by_ids(snapshots).commit()
