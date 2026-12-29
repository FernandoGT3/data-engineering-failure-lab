"""Somebody downstream, who keeps a copy of the orders and tells others about them.

What it has told cannot be taken back. It can be corrected, by a follower that notices.
"""

from dataclasses import dataclass, field

from pyiceberg.manifest import ManifestEntryStatus

from failure_lab.lakehouse.inspection import Inspection, rows_of
from failure_lab.lakehouse.memory import Undecided, ancestors

Order = tuple


@dataclass
class Follower:
    strategy: str
    copy: dict[str, Order] = field(default_factory=dict)
    seen: str | None = None  # the snapshot that was current at the last look
    sequence: int = 0  # and its number
    told: list[str] = field(default_factory=list)  # orders, in messages that others have acted on
    corrected: list[str] = field(default_factory=list)  # "this order does not exist after all"

    def look(self, table: Inspection) -> None:
        current = table.table.current_snapshot()
        if self.strategy == "compare-all":
            self._replace(table.state(table.current)["orders"])
        elif self.strategy == "newer-snapshots":
            self._apply(table, [s for s in table.table.snapshots() if self._is_newer(s)])
        else:
            chain = ancestors(table.table.metadata)
            ids = [str(snapshot.snapshot_id) for snapshot in chain]
            if self.seen is None or self.seen in ids:
                newer = chain[: ids.index(self.seen)] if self.seen else chain
                self._apply(table, newer[::-1])
            elif self.seen in {str(s.snapshot_id) for s in table.table.snapshots()}:
                # Taken back. What was seen is still there, so the difference can be known.
                self._replace(table.state(table.current)["orders"])
            else:
                raise Undecided(f"snapshot {self.seen} is gone, and with it what has changed since")
        self.seen, self.sequence = str(current.snapshot_id), current.sequence_number

    def _is_newer(self, snapshot) -> bool:
        return snapshot.sequence_number > self.sequence

    def _apply(self, table: Inspection, snapshots) -> None:
        """What each of these snapshots has changed, in their order."""
        before = dict(self.copy)
        for snapshot in snapshots:
            removed, added = _changes(table, snapshot)
            for row in removed:
                self.copy.pop(row[0], None)
            for row in added:
                self.copy[row[0]] = row
        self._tell(before)

    def _replace(self, rows: list[Order]) -> None:
        before, self.copy = self.copy, {row[0]: row for row in rows}
        self._tell(before)

    def _tell(self, before: dict[str, Order]) -> None:
        self.told += sorted(self.copy.keys() - before.keys())
        # An order that was removed by the business is corrected as well. That is not wrong.
        self.corrected += sorted(before.keys() - self.copy.keys())


def _changes(table: Inspection, snapshot) -> tuple[list[Order], list[Order]]:
    """The rows of the data files that this snapshot has removed, and of those that it has added."""
    files: dict[int, list[str]] = {ManifestEntryStatus.DELETED: [], ManifestEntryStatus.ADDED: []}
    for manifest in snapshot.manifests(table.table.io):
        if manifest.added_snapshot_id != snapshot.snapshot_id:
            continue
        for entry in manifest.fetch_manifest_entry(table.table.io, discard_deleted=False):
            if entry.status in files:
                files[entry.status].append(entry.data_file.file_path.removeprefix("file://"))
    removed, added = files.values()
    return rows_of(removed), rows_of(added)
