"""Expires snapshots with PyIceberg, and deletes files by itself, because PyIceberg 0.12 does not.

It deletes only in a warehouse that an experiment has marked as disposable when it made it. Before
that it always writes down what it found, what refers to it, and what it is about to do.

A **dry run** goes through the same decisions with a table that nobody can write to. It says what a
run would do if nothing changes until then, and is no permission: a run decides everything again. It
can be given the plan of a dry run. Then it deletes nothing that is not in it.

At the end it says in one word what it did. ``cleaning.py`` has the words.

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

from pyiceberg.exceptions import CommitFailedException
from pyiceberg.io import OutputFile
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.table import StaticTable, Table, TableProperties

from failure_lab.journal import Journal, read_journal
from failure_lab.lakehouse.catalogs import IDENTIFIER, SCHEMA
from failure_lab.lakehouse.memory import ancestors, carried
from failure_lab.lakehouse.observed import ObservedCatalog, Observer, Strike, kind_of, watch
from failure_lab.lakehouse.recovery import expiry, without_the_mark
from failure_lab.lakehouse.registry import Registry
from failure_lab.lakehouse.writer import URI_VARIABLE, classify

MARKER = "DISPOSABLE"  # in the root of a warehouse, with the name of its catalog
FENCE = "failure-lab.fence"  # in the summary of a snapshot that only exists to be in the way
EXIT_DEFERRED, EXIT_UNKNOWN = 7, 8
ATTEMPTS = 5  # to expire, or to build a fence, while others commit
# Where a cleaner can be stopped.
NAME, BETWEEN, DELETING = "maintenance", "between the two steps", "after the first file"


class Deferred(Exception):
    """It cannot be shown that it is safe, so nothing was deleted."""


class Unknown(Exception):
    """The catalog has been asked for a change, and nobody can say whether it was made."""


class NotDisposable(RuntimeError):
    """This is not a place where the lab may delete anything."""


class ReadOnly(RuntimeError):
    """A dry run has tried to change something. That is a mistake in this module."""


def _path(location: str) -> Path:
    if "://" in location and not location.startswith("file://"):
        raise NotDisposable("this lab only knows files of this machine")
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


def _directory(table: Table) -> Path:
    return _path(table.location()).resolve()


def stored(table: Table) -> dict[str, Path]:
    """Everything that is in the storage of the table now, by its path below the table's directory.

    The name alone is not enough. Partitions have directories, and files that were not written by
    PyIceberg may have the same name in each of them.
    """
    root, found = _directory(table), {}
    for path in root.rglob("*"):
        if path.is_symlink():
            raise Deferred(f"{path.relative_to(root)} is a link, so one file may have two paths")
        if path.is_file():
            found[path.relative_to(root).as_posix()] = path
    return found


def _key(root: Path, location: str) -> str:
    """The same for a file that the metadata names. One that is elsewhere keeps its whole path."""
    path = _path(location).resolve()
    return path.relative_to(root).as_posix() if path.is_relative_to(root) else path.as_posix()


def references(
    table: Table, only_current: bool = False, without: Collection[int] = ()
) -> dict[str, list[str]]:
    """What the metadata needs, by path: the snapshots, or the log of its versions."""
    metadata, root = table.metadata, _directory(table)
    found: dict[str, list[str]] = {_key(root, table.metadata_location): ["current version"]}
    snapshots = [table.current_snapshot()] if only_current else table.snapshots()
    if not only_current:
        for entry in metadata.metadata_log:
            found.setdefault(_key(root, entry.metadata_file), []).append("log of versions")
    for snapshot in filter(None, snapshots):
        if snapshot.snapshot_id in without:
            continue
        files = {snapshot.manifest_list}
        for manifest in snapshot.manifests(table.io):
            files.add(manifest.manifest_path)
            for entry in manifest.fetch_manifest_entry(table.io, discard_deleted=True):
                files.add(entry.data_file.file_path)
        for file in files:
            found.setdefault(_key(root, file), []).append(str(snapshot.snapshot_id))
    return found


def reported_as_failed(journal: Path, window: float) -> set[str]:
    """From the logs of the writers: names of files of commits that were refused, or never heard of.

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


# --- a table that cannot be changed ---------------------------------------------------------------


class ReadingIO(PyArrowFileIO):
    """Opens files, and neither makes nor deletes any."""

    def new_output(self, location: str) -> OutputFile:
        raise ReadOnly("a dry run wanted to write a file")

    def delete(self, location) -> None:
        raise ReadOnly("a dry run wanted to delete a file")


def frozen(table: Table) -> Table:
    """The same version of the table, without its catalog. Nothing can be committed through it."""
    where = f"{__name__}.{ReadingIO.__name__}"
    return StaticTable.from_metadata(table.metadata_location, {"py-io-impl": where})


# --- the strategies -------------------------------------------------------------------------------


class Cleaner:
    """``run`` does it. ``state`` says what has come of it, also if it was ended by an exception."""

    def __init__(self, load: Callable[[], Table], config: dict, observer: Observer) -> None:
        self._dry = bool(config.get("dry_run"))
        self._load = (lambda: frozen(load())) if self._dry else load
        self._config, self._observer = config, observer
        self._registry: Registry | None = config.get("registry")
        self._window = config["window"]
        self._protected: dict[str, list[str]] = {}
        self._committing = False
        self.state = "unknown"  # until it is known
        self.changes: list[str] = []  # of the metadata. In a dry run, those that a run would make
        self.deleted: list[str] = []
        self._expired: set[int] = set()  # in a dry run, those that would be
        self._gone: list[str] = []
        self._inventory: dict[str, dict] = {}

    def run(self) -> None:
        self._observer.begin(NAME)
        reason = None
        try:
            wanted = getattr(self, "_" + self._config["strategy"].replace("-", "_"))()
            if wanted is not None:
                self._delete(wanted)
            self.state = "finished" if self.changes or self.deleted else "nothing"
        except Deferred as error:
            reason, self.state = str(error), "expired" if self.changes else "untouched"
            if not self._dry:
                raise
        except Unknown as error:
            reason = str(error)
            raise
        except Exception as error:
            reason = type(error).__name__
            raise
        finally:
            if self._dry and self.state != "unknown":  # half a plan would look like a whole one
                self.state = "planned"
                self._write_plan(reason)
            self._observer.note(
                "ended",
                state=self.state,
                reason=reason,
                changes=self.changes,
                deleted=len(self.deleted),
            )

    # Each one returns the files that it takes for useless.

    def _current_only(self) -> list[Path]:
        self._expire()
        return self._without(self._needed(only_current=True), stored(self._load()))

    def _unreferenced(self) -> list[Path]:
        self._expire()
        return self._without(self._needed(), stored(self._load()))

    def _older_than(self) -> list[Path]:
        before = time.time() - self._window
        return [path for path in self._unreferenced() if path.stat().st_mtime < before]

    def _by_report(self) -> list[Path]:
        self._expire()
        failed = reported_as_failed(Path(self._config["journal"]), self._window)
        self._observer.reach(BETWEEN)
        found = [path for _, path in sorted(stored(self._load()).items()) if path.name in failed]
        names = [path.name for path in found]
        if twice := sorted({name for name in names if names.count(name) > 1}):
            # The logs only have names. One of these files may be the one that the table needs.
            raise Deferred(f"there are several files with the name {', '.join(twice)}")
        return found

    def _leases(self) -> list[Path]:
        self._expire()
        # In this order. Whoever has made one of these files had signed in before.
        there = stored(self._load())
        if active := self._registry.active():
            raise Deferred(f"registered as active: {', '.join(active)}")
        return self._without(self._needed(), there)

    def _fenced(self) -> list[Path]:
        # Absent means 4. The library then repeats a refused commit, with the same data files.
        if self._load().properties.get(TableProperties.COMMIT_NUM_RETRIES) != "0":
            raise Deferred("writers of this table may repeat a refused commit with the same files")
        self._expire()
        # In this order. All commits that these files were made for have begun before the fence.
        there = stored(self._load())
        if not self._without(self._needed(), there, stop=False):
            return []  # so there is no reason to be in the way of anybody
        self._nobody_reads()
        self._fence()
        self._nobody_reads()
        return self._without(self._needed(), there)

    def _delete_first(self) -> None:
        table = self._load()
        self._delete(self._without(self._needed(self._going(table)), stored(table), stop=False))
        self._observer.reach(BETWEEN)
        self._expire()

    # What they have in common.

    def _needed(self, without: Collection[int] = (), only_current: bool = False) -> dict:
        needed = references(self._load(), only_current, {*without, *self._expired})
        if self._dry and self.changes and only_current:
            # A run would have made a newer version by now. Then this one is an old one.
            needed = {key: by for key, by in needed.items() if by != ["current version"]}
        return needed

    def _without(
        self, needed: dict[str, list[str]], there: dict[str, Path], stop: bool = True
    ) -> list[Path]:
        self._protected = needed
        if stop:
            self._observer.reach(BETWEEN)
        return [path for key, path in sorted(there.items()) if key not in needed]

    def _nobody_reads(self) -> None:
        # A reader does not commit, so there is nothing that could refuse it.
        if readers := self._registry.active("reader"):
            raise Deferred(f"registered as reading: {', '.join(readers)}")

    def _going(self, table: Table) -> list[int]:
        """All but the current snapshot. A fence has no content, so what it stands on stays too.

        Otherwise each maintenance would expire the last one's work, and need a fence again.
        """
        if not self._config["expire"]:
            return []
        kept = set()
        for snapshot in ancestors(table.metadata):
            kept.add(snapshot.snapshot_id)
            if FENCE not in snapshot.summary.additional_properties:
                break
        going = [s.snapshot_id for s in table.snapshots() if s.snapshot_id not in kept]
        return without_the_mark(table.metadata, going)

    def _expire(self) -> None:
        def expire() -> None:
            table = self._load()
            going = [snapshot for snapshot in self._going(table) if snapshot not in self._expired]
            if not going:
                return
            if self._dry:
                self._expired |= set(going)
            else:
                self._committing = True
                expiry(table, going)
            self.changes.append("expired")
            self._gone += map(str, going)
            self._observer.note("would expire" if self._dry else "expired", snapshots=self._gone)

        self._again(expire)

    def _fence(self) -> None:
        if self._dry:
            self.changes.append("fence")
        else:
            self._again(self._build_fence)

    def _build_fence(self) -> None:
        """Every commit that is under way expects a snapshot that is not the current one any more.

        It has to be a snapshot. A writer does not compare anything else.
        """
        table = self._load()
        summary = {FENCE: "true", **carried(table.metadata)}
        self._committing = True
        table.append(SCHEMA.as_arrow().empty_table(), snapshot_properties=summary)
        self.changes.append("fence")
        self._observer.note("fence", snapshot=str(table.metadata.current_snapshot_id))

    def _again(self, step: Callable[[], None]) -> None:
        for _ in range(ATTEMPTS):
            self._committing = False
            try:
                return step()
            except CommitFailedException:
                time.sleep(0.05)
            except (Deferred, NotDisposable, ReadOnly):
                raise
            except Exception as error:
                what = f"{type(error).__name__}: {str(error).splitlines()[0]}"
                kind = classify(error, self._committing)
                if kind == "unknown":
                    raise Unknown(f"nobody has said whether the change was made. {what}") from error
                if kind == "unreachable":
                    raise Deferred(f"the catalog does not answer. {what}") from error
                if kind != "refused":
                    raise
                time.sleep(0.05)
        raise Deferred(f"others were faster {ATTEMPTS} times")

    def _delete(self, files: list[Path]) -> None:
        there, chosen = stored(self._load()), set(files)
        inventory = {
            key: {
                "file": key,
                "kind": kind_of(str(path)),
                "bytes": path.stat().st_size,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                "age_seconds": round(time.time() - path.stat().st_mtime, 2),
                "needed_by": self._protected.get(key, []),
                "decision": "delete" if path in chosen else "keep",
            }
            for key, path in sorted(there.items())
        }
        if plan := self._config.get("plan"):
            self._only_as_planned(json.loads(Path(plan).read_text()), inventory)
        going = [key for key, entry in inventory.items() if entry["decision"] == "delete"]
        seen = {key: _identity(there[key]) for key in going}
        self._inventory = inventory
        self._write_plan()
        self._observer.note("planned", delete=going)
        if self._dry:
            return
        for key in going:
            if _identity(there[key]) != seen[key]:
                self._observer.note("kept", file=key, reason="not the file that was looked at")
                continue
            remove(self._config["warehouse"], self._config["catalog"], [there[key]])
            self.deleted.append(key)
            self._observer.note("deleted", file=key)
            if len(self.deleted) == 1:
                self._observer.reach(DELETING)

    @staticmethod
    def _only_as_planned(plan: dict, inventory: dict[str, dict]) -> None:
        """Somebody has read the plan, and nothing else. What it does not have, stays."""
        agreed = {e["file"]: e["sha256"] for e in plan["files"] if e["decision"] == "delete"}
        for key, entry in inventory.items():
            if entry["decision"] == "delete" and agreed.get(key) != entry["sha256"]:
                entry |= {"decision": "keep", "note": "not in the plan, or not the same file"}

    def _write_plan(self, deferred: str | None = None) -> None:
        about = {
            "only_a_plan": self._dry,
            "strategy": self._config["strategy"],
            "version": _path(self._load().metadata_location).name,
            # What has been done to the metadata before, or would have to be done.
            "changes": self.changes,
            "expires": self._gone,
            "would_be_deferred": deferred,
            "files": list(self._inventory.values()),
        }
        if self._dry:
            about["only_if"] = PREMISES
        Path(self._config["inventory"]).write_text(json.dumps(about, indent=2) + "\n")


# A plan is a look at one moment. None of this can be known in advance.
PREMISES = [
    "nobody commits to the table, goes back or expires snapshots",
    "nobody signs in as a reader or a writer",
    "the catalog accepts the changes of the metadata that come first",
    "no file is added or replaced",
]


def _identity(path: Path) -> tuple[int, ...] | None:
    try:
        found = path.stat()
    except FileNotFoundError:
        return None
    return found.st_ino, found.st_size, found.st_mtime_ns


def last_word(entries: Iterable[dict], who: str, attempt: int) -> dict:
    """What a maintenance said in the end. One that was killed did not say anything."""
    said = {"state": "unknown", "reason": "it never ended", "changes": None, "deleted": None}
    for entry in entries:
        if (entry["writer"], entry["attempt"], entry["step"]) == (who, attempt, "ended"):
            said = {key: entry[key] for key in said}
    return said


def main(path: str) -> int:
    config = json.loads(Path(path).read_text())
    journal = Journal(Path(config["journal"]), config["attempt"], {"writer": config["writer"]})
    observer = watch(
        Observer(journal, Strike(**config["strike"]) if config.get("strike") else None)
    )
    catalog = ObservedCatalog(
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
    except Unknown:
        return EXIT_UNKNOWN
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
