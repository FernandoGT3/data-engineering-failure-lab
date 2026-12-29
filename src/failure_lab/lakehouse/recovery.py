"""Going back and forgetting, with and without a note for those who come later.

The functions named ``plain_`` only call PyIceberg. The others do the same in one commit with what
``decided`` has to know afterwards.
"""

import json
from collections.abc import Mapping

from pyiceberg.table import Table
from pyiceberg.table.update.snapshot import ExpireSnapshots, ManageSnapshots

from failure_lab.lakehouse.catalogs import SCHEMA
from failure_lab.lakehouse.memory import AGAIN, DROPPED, KEPT, LEDGER, ancestors, entries

TAKEN_BACK = "failure-lab.taken-back"  # in the summary of the snapshot that a rollback adds


class DecisionMissing(ValueError):
    """The rollback would take operations back that nobody has decided about."""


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
    if missing := sorted(taken_back.keys() - decisions.keys()):
        raise DecisionMissing(f"what is to happen with {', '.join(missing)}?")
    if wrong := {word for word in decisions.values() if word not in (AGAIN, DROPPED)}:
        raise ValueError(f"not a decision: {', '.join(sorted(wrong))}")
    with table.transaction() as transaction:
        ManageSnapshots(transaction).rollback_to_snapshot(snapshot)
        words = {operation: decisions[operation] for operation in taken_back}
        transaction.append(
            SCHEMA.as_arrow().empty_table(), snapshot_properties={TAKEN_BACK: json.dumps(words)}
        )
        transaction.set_properties(
            {
                LEDGER + operation: json.dumps(entry | {"state": decisions[operation]})
                for operation, entry in taken_back.items()
            }
        )


def all_but_current(table: Table) -> list[int]:
    current = table.metadata.current_snapshot_id
    return [s.snapshot_id for s in table.snapshots() if s.snapshot_id != current]


def plain_expiry(table: Table, snapshots: list[int]) -> None:
    table.maintenance.expire_snapshots().by_ids(snapshots).commit()


def expiry(table: Table, snapshots: list[int]) -> None:
    """Expire, and note which of their operations are in effect. Others stay as they are."""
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
