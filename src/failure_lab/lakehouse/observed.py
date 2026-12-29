"""PyIceberg as it is, with somebody who takes notes, and who can stop the process at one moment.

Nothing here changes what the library writes, asks or decides. The moments are real events: a file
that is about to be created, or a statement that PostgreSQL or SQLite has executed.
"""

import os
import re
import signal
import threading
from dataclasses import dataclass

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.io import InputFile, OutputFile, OutputStream
from pyiceberg.io.pyarrow import PyArrowFileIO
from sqlalchemy import event

from failure_lab.journal import Journal
from failure_lab.lakehouse.scenarios import COMMITTED, DATA, MANIFESTS, METADATA, SWAPPING

KINDS = {
    r"/data/.*\.parquet$": "data",
    r"/metadata/snap-.*\.avro$": "manifest-list",
    r"/metadata/.*-m\d+\.avro$": "manifest",
    r"/metadata/.*\.metadata\.json$": "metadata",
}
THE_SWAP = "UPDATE iceberg_tables"


def kind_of(location: str) -> str:
    return next((kind for pattern, kind in KINDS.items() if re.search(pattern, location)), "other")


@dataclass(frozen=True)
class Strike:
    operation: str
    point: str
    how: str  # "kill", or "freeze" until somebody sends SIGCONT


class Observer:
    def __init__(self, journal: Journal | None = None, strike: Strike | None = None) -> None:
        self._journal, self._strike = journal, strike
        self._operation: str | None = None
        self._first_of: set[str] = set()
        self._one_at_a_time = threading.Lock()  # the library writes manifests in threads

    def begin(self, operation: str) -> None:
        self._operation, self._first_of = operation, set()
        self.note("begins")

    def note(self, step: str, **details) -> None:
        if self._journal:
            self._journal.append({"step": step, "operation": self._operation, **details})

    def reach(self, point: str) -> None:
        self.note("reached", point=point)
        strike = self._strike
        if strike is None or (strike.operation, strike.point) != (self._operation, point):
            return
        self._strike = None  # once
        self.note("struck", point=point, how=strike.how)
        # To the whole process, at once. It cannot be caught, and nothing gets time to clean up.
        os.kill(os.getpid(), signal.SIGKILL if strike.how == "kill" else signal.SIGSTOP)
        self.note("resumed", point=point)

    def creates(self, location: str) -> None:
        kind = kind_of(location)
        # What came before is complete now. A commit may write several manifests: the first counts.
        point = {"manifest": DATA, "manifest-list": MANIFESTS}.get(kind)
        with self._one_at_a_time:
            if point and kind not in self._first_of:
                self.reach(point)
            self._first_of.add(kind)
            self.note("creates", kind=kind, file=location.rsplit("/", 1)[-1])


# The library makes its FileIO by itself, from the name of a class. That one finds its observer here
observer = Observer()


def watch(new: Observer) -> Observer:
    global observer
    observer = new
    return new


class ObservedFileIO(PyArrowFileIO):
    def new_output(self, location: str) -> OutputFile:
        return _ObservedOutput(super().new_output(location))

    def delete(self, location) -> None:
        name = location if isinstance(location, str) else location.location
        observer.note("deletes", kind=kind_of(name), file=name.rsplit("/", 1)[-1])
        super().delete(location)


class _ObservedOutput(OutputFile):
    def __init__(self, output: OutputFile) -> None:
        super().__init__(output.location)
        self._output = output

    def create(self, overwrite: bool = False) -> OutputStream:
        observer.creates(self.location)
        return self._output.create(overwrite)

    def __len__(self) -> int:
        return len(self._output)

    def exists(self) -> bool:
        return self._output.exists()

    def to_input_file(self) -> InputFile:
        return self._output.to_input_file()


class ObservedCatalog(SqlCatalog):
    def __init__(self, name: str, **properties: str) -> None:
        super().__init__(name, **properties)
        event.listen(self.engine, "before_cursor_execute", self._before)
        event.listen(self.engine, "after_cursor_execute", self._after)

    @staticmethod
    def _before(_connection, _cursor, statement: str, *_) -> None:
        if statement.startswith(THE_SWAP):
            observer.reach(METADATA)

    @staticmethod
    def _after(_connection, cursor, statement: str, *_) -> None:
        if statement.startswith(THE_SWAP) and cursor.rowcount == 1:
            observer.reach(SWAPPING)

    def commit_table(self, table, requirements, updates):
        observer.note("commit", planned_for=_snapshot(table.metadata))
        try:
            response = super().commit_table(table, requirements, updates)
        except CommitFailedException as error:
            # Either the library compares the versions before it asks, or the catalog says no.
            by = "catalog" if "updated by another process" in str(error) else "library"
            observer.note("refused", by=by, reason=str(error))
            raise
        observer.note(
            "confirmed",
            snapshot=_snapshot(response.metadata),
            metadata=response.metadata_location.rsplit("/", 1)[-1],
        )
        observer.reach(COMMITTED)
        return response


def _snapshot(metadata) -> str | None:
    """As text, because JavaScript cannot hold these numbers."""
    return None if metadata.current_snapshot_id is None else str(metadata.current_snapshot_id)
