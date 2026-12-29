"""Expires snapshots with PyIceberg, and deletes files by itself, because PyIceberg 0.12 does not.

It deletes only in a warehouse that an experiment has marked as disposable when it made it. Before
that it always writes down what it found, what refers to it, and what it is about to do.

It knows the table, the storage, the registry and the logs of the writers. It does not know what the
experiment knows.
"""

import hashlib
import json
import os
import sys
import time
from collections.abc import Callable, Collection, Iterable
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.table import Table, TableProperties

from failure_lab.journal import Journal, read_journal
from failure_lab.lakehouse.catalogs import IDENTIFIER, SCHEMA
from failure_lab.lakehouse.memory import carried
from failure_lab.lakehouse.observed import Observer, Strike, kind_of
from failure_lab.lakehouse.recovery import all_but_current, plain_expiry
from failure_lab.lakehouse.registry import Registry
from failure_lab.lakehouse.writer import URI_VARIABLE

MARKER = "DISPOSABLE"  # in the root of a warehouse, with the name of its catalog
FENCE = "failure-lab.fence"  # in the summary of a snapshot that only exists to be in the way
EXIT_DEFERRED = 7
ATTEMPTS = 5  # to expire, or to build a fence, while others commit
# Where a cleaner can be stopped.
NAME, BETWEEN, DELETING = "maintenance", "between the two steps", "after the first file"


class Deferred(Exception):
    """It cannot be shown that it is safe, so nothing was deleted."""


class NotDisposable(RuntimeError):
    """This is not a place where the lab may delete anything."""


def _path(location: str) -> Path:
    return Path(location.removeprefix("file://"))


# --- deleting -------------------------------------------------------------------------------------


def make_disposable(warehouse: str, catalog: str) -> None:
    """Only for a warehouse that the caller has just made."""
    (_path(warehouse) / MARKER).write_text(catalog + "\n")


def remove(warehouse: str, catalog: str, files: Iterable[Path]) -> list[str]:
    """Deletes these files, and nothing if one of them is not what it should be."""
    root = _path(warehouse).resolve()
    marker, files = root / MARKER, list(files)
    if not marker.is_file() or marker.read_text() != catalog + "\n":
        raise NotDisposable(f"{root.name} is not marked as the disposable warehouse of {catalog}")
    for file in files:
        inside = file.resolve().is_relative_to(root) and not file.is_symlink()
        if not inside or not file.is_file() or kind_of(str(file)) == "other":
            raise NotDisposable(f"{file.name} is not a file of a table in this warehouse")
    for file in files:
        file.unlink()
    return [file.name for file in files]


# --- looking --------------------------------------------------------------------------------------


def stored(table: Table) -> dict[str, Path]:
    """Everything that is in the storage of the table now, by name."""
    return {path.name: path for path in _path(table.location()).rglob("*") if path.is_file()}


def references(
    table: Table, only_current: bool = False, without: Collection[int] = ()
) -> dict[str, list[str]]:
    """What the metadata needs, by name of the file: the snapshots, or the log of its versions."""
    metadata = table.metadata
    found: dict[str, list[str]] = {_path(table.metadata_location).name: ["current version"]}
    snapshots = [table.current_snapshot()] if only_current else table.snapshots()
    if not only_current:
        for entry in metadata.metadata_log:
            found.setdefault(_path(entry.metadata_file).name, []).append("log of versions")
    for snapshot in filter(None, snapshots):
        if snapshot.snapshot_id in without:
            continue
        files = {snapshot.manifest_list}
        for manifest in snapshot.manifests(table.io):
            files.add(manifest.manifest_path)
            for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True):
                files.add(entry.data_file.file_path)
        for file in files:
            found.setdefault(_path(file).name, []).append(str(snapshot.snapshot_id))
    return found


def reported_as_failed(journal: Path, window: float) -> set[str]:
    """From the logs of the writers: files of commits that were refused, or never heard of again.

    Only what a writer says itself counts: ``conflict`` and ``done``. The log also has what this lab
    has seen inside of the library (``refused``, ``confirmed``), and no other maintenance has that.
    """
    pending: dict[tuple, tuple[str, set[str]]] = {}
    failed: set[str] = set()
    for entry in read_journal(journal):
        attempt = (entry["writer"], entry["attempt"])
        _, files = pending.get(attempt, ("", set()))
        if entry["step"] == "creates":
            files = files | {entry["file"]}
        elif entry["step"] == "conflict":
            failed, files = failed | files, set()
        elif entry["step"] == "done":
            files = set()
        pending[attempt] = (entry["at"], files)
    silent_since = (datetime.now(UTC) - timedelta(seconds=window)).isoformat()
    for last, files in pending.values():
        if last < silent_since:
            failed |= files
    return failed


# --- the strategies -------------------------------------------------------------------------------


class Cleaner:
    def __init__(self, load: Callable[[], Table], config: dict, observer: Observer) -> None:
        self._load, self._config, self._observer = load, config, observer
        self._registry: Registry | None = config.get("registry")
        self._window = config["window"]
        self._protected: dict[str, list[str]] = {}

    def run(self) -> None:
        self._observer.begin(NAME)
        wanted = getattr(self, "_" + self._config["strategy"].replace("-", "_"))()
        self._delete(wanted)

    # Each one returns the files that it takes for useless.

    def _current_only(self) -> list[Path]:
        self._expire()
        return self._without(references(self._load(), only_current=True), stored(self._load()))

    def _unreferenced(self) -> list[Path]:
        self._expire()
        return self._without(references(self._load()), stored(self._load()))

    def _older_than(self) -> list[Path]:
        before = time.time() - self._window
        return [path for path in self._unreferenced() if path.stat().st_mtime < before]

    def _by_report(self) -> list[Path]:
        self._expire()
        failed = reported_as_failed(Path(self._config["journal"]), self._window)
        self._observer.reach(BETWEEN)
        return [path for name, path in sorted(stored(self._load()).items()) if name in failed]

    def _leases(self) -> list[Path]:
        self._expire()
        # In this order. Whoever has made one of these files had signed in before.
        there = stored(self._load())
        if active := self._registry.active():
            raise Deferred(f"registered as active: {', '.join(active)}")
        return self._without(references(self._load()), there)

    def _fenced(self) -> list[Path]:
        # Absent means 4. The library then repeats a refused commit, with the same data files.
        if self._load().properties.get(TableProperties.COMMIT_NUM_RETRIES) != "0":
            raise Deferred("writers of this table may repeat a refused commit with the same files")
        self._expire()
        # In this order. All commits that these files were made for have begun before the fence.
        there = stored(self._load())
        self._again(self._build_fence)
        # A reader does not commit, so there is nothing that could refuse it.
        if readers := self._registry.active("reader"):
            raise Deferred(f"registered as reading: {', '.join(readers)}")
        return self._without(references(self._load()), there)

    def _delete_first(self) -> list[Path]:
        table = self._load()
        needed = references(table, without=self._going(table))
        self._delete(self._without(needed, stored(table), stop=False))
        self._observer.reach(BETWEEN)
        self._expire()
        return []

    # What they have in common.

    def _without(
        self, needed: dict[str, list[str]], there: dict[str, Path], stop: bool = True
    ) -> list[Path]:
        self._protected = needed
        if stop:
            self._observer.reach(BETWEEN)
        return [path for name, path in sorted(there.items()) if name not in needed]

    def _going(self, table: Table) -> list[int]:
        return all_but_current(table) if self._config["expire"] else []

    def _expire(self) -> None:
        def expire() -> None:
            table = self._load()
            if going := self._going(table):
                plain_expiry(table, going)
                self._observer.note("expired", snapshots=[str(snapshot) for snapshot in going])

        self._again(expire)

    def _build_fence(self) -> None:
        """Every commit that is under way expects a snapshot that is not the current one any more.

        It has to be a snapshot. A writer does not compare anything else.
        """
        table = self._load()
        summary = {FENCE: "true", **carried(table.metadata)}
        table.append(SCHEMA.as_arrow().empty_table(), snapshot_properties=summary)
        self._observer.note("fence", snapshot=str(table.metadata.current_snapshot_id))

    @staticmethod
    def _again(step: Callable[[], None]) -> None:
        for _ in range(ATTEMPTS):
            try:
                return step()
            except CommitFailedException:
                time.sleep(0.05)
        raise Deferred(f"others were faster {ATTEMPTS} times")

    def _delete(self, files: list[Path]) -> None:
        inventory = [
            {
                "file": path.name,
                "kind": kind_of(str(path)),
                "bytes": path.stat().st_size,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "age_seconds": round(time.time() - path.stat().st_mtime, 2),
                "needed_by": self._protected.get(name, []),
                "decision": "delete" if path in files else "keep",
            }
            for name, path in sorted(stored(self._load()).items())
        ]
        plan = Path(self._config["inventory"])
        plan.write_text(json.dumps(inventory, indent=2) + "\n")
        self._observer.note("planned", delete=[path.name for path in files])
        if self._config.get("dry_run"):
            return
        for number, path in enumerate(files):
            remove(self._config["warehouse"], self._config["catalog"], [path])
            self._observer.note("deleted", file=path.name)
            if number == 0:
                self._observer.reach(DELETING)


def main(path: str) -> int:
    config = json.loads(Path(path).read_text())
    journal = Journal(Path(config["journal"]), config["attempt"], {"writer": config["writer"]})
    observer = Observer(journal, Strike(**config["strike"]) if config.get("strike") else None)
    catalog = SqlCatalog(
        config["catalog"],
        uri=os.environ[URI_VARIABLE],
        warehouse=config["warehouse"],
        init_catalog_tables="false",
    )
    about = {
        **config,
        "registry": Registry(catalog),
        "inventory": path.removesuffix(".json") + "-inventory.json",
    }
    try:
        Cleaner(lambda: catalog.load_table(IDENTIFIER), about, observer).run()
    except Deferred as error:
        observer.note("deferred", reason=str(error))
        return EXIT_DEFERRED
    observer.note("finished")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
