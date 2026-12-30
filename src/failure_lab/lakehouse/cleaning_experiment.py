"""F19: lets the maintenance loose on tables where others are at work, and looks at what is left."""

import time
from dataclasses import asdict
from pathlib import Path

from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.table import TableProperties

from failure_lab.journal import read_journal
from failure_lab.lakehouse import catalogs
from failure_lab.lakehouse.catalogs import IDENTIFIER
from failure_lab.lakehouse.cleaning import CLEANED, WINDOW
from failure_lab.lakehouse.history_experiment import current_after, verdict
from failure_lab.lakehouse.inspection import Inspection
from failure_lab.lakehouse.maintenance import (
    BETWEEN,
    EXIT_DEFERRED,
    NAME,
    make_disposable,
    references,
    stored,
)
from failure_lab.lakehouse.reference import expected_state
from failure_lab.lakehouse.registry import Registry
from failure_lab.lakehouse.scenarios import COMMITTED, METADATA, VARIANTS, Options
from failure_lab.lakehouse.stage import KILLED, Process, Stage
from failure_lab.lakehouse.tables import RELATIONS, digest
from failure_lab.lakehouse.workload import Operation, one_after_the_other
from failure_lab.lakehouse.writer import table_properties
from failure_lab.validation import State, compare_states

HANGS = 5  # how many operations are done before the one that hangs or dies
PATIENT = 60.0  # a window that no writer of this lab exceeds, unless it is stopped
UNREADABLE = (FileNotFoundError, NoSuchTableError, OSError)


class Reader:
    """Has planned which files to read, as a long query does, and reads them later."""

    def __init__(self, stage: Stage, snapshot: int) -> None:
        self._registry = Registry(stage.catalog)
        self._registry.enter("reader", "reader", str(snapshot))
        self._scan = stage.catalog.load_table(IDENTIFIER).scan(snapshot_id=snapshot)
        self._files = [Path(task.file.file_path[7:]) for task in self._scan.plan_files()]

    def read(self) -> list[tuple] | None:
        """None if a file is gone."""
        try:
            rows = self._scan.to_arrow().to_pylist()
        except UNREADABLE:
            return None
        finally:
            self._registry.leave("reader")
        return sorted(tuple(row[c] for c in RELATIONS["orders"].columns) for row in rows)

    @property
    def missing(self) -> list[str]:
        return sorted(file.name for file in self._files if not file.exists())


def cleaned(name: str, strategy: str, options: Options, kind: str, root: Path) -> list[dict]:
    properties = table_properties(VARIANTS["lineage"])
    if name == "late-writer-repeats":
        properties = {
            TableProperties.COMMIT_NUM_RETRIES: "4",
            TableProperties.COMMIT_MIN_RETRY_WAIT_MS: "1",
        }
    # With a memory that survives the expiry, because this is about files. See FORGOTTEN for others.
    writes = "operation-id" if name == "late-writer-repeats" else "carried"
    stage = Stage(f"{name}--{strategy}", writes, kind, root, properties)
    make_disposable(catalogs.warehouse(stage.directory), stage.name)
    Registry(stage.catalog).create()
    operations = one_after_the_other(options.seed, options.orders)

    def work(who: str, todo: list[Operation], strike: dict | None = None) -> Process:
        return stage.start(who, todo, strike, register=True)

    def clean(**more) -> int:
        window = PATIENT if name == "young-writer" else WINDOW
        config = {
            "strategy": strategy,
            "window": window,
            "expire": name in ("old-reader", "killed-cleaner"),
        }
        return stage.finish(stage.launch("maintenance", "cleaner", config | more))

    hung = reader = None
    if name in ("old-reader", "killed-cleaner"):
        stage.check("the writer failed", stage.finish(work("writer", operations)) == 0)
        if name == "old-reader":
            reader = Reader(stage, current_after(stage, operations[HANGS].id))
    else:
        stops = operations[HANGS].id
        stage.check("setup failed", stage.finish(work("writer", operations[:HANGS])) == 0)
        point = COMMITTED if name == "published-unheard" else METADATA
        how = "kill" if name in ("dead-writer", "published-unheard") else "freeze"
        hung = work("hung", operations, {"operation": stops, "point": point, "how": how})
        if how == "kill":
            stage.check("the writer was not killed", stage.finish(hung) == KILLED)
            if name == "dead-writer":
                code = stage.finish(work("writer", operations))
                stage.check("the other writer failed", code == 0)
        else:
            hung.wait_until_frozen()

    before = _readable(stage)
    files_before = _files(stage)
    snapshots_before = _snapshots(before)
    if name != "young-writer":
        time.sleep(WINDOW + 0.1)
    interim: dict = {}
    if name == "killed-cleaner":
        strike = {"operation": NAME, "point": BETWEEN, "how": "kill"}
        stage.check("the cleaner was not killed", clean(strike=strike) == KILLED)
        interim = _damage(stage, snapshots_before)
    after_kill = _files(stage)
    code = clean()
    stage.check(f"the cleaner ended with {code}", code in (0, EXIT_DEFERRED))
    after = _damage(stage, snapshots_before)
    files_after = _files(stage)
    deleted = sorted(set(files_before) - set(files_after))
    if code == EXIT_DEFERRED:
        stage.check("deferred, and files are gone", not deleted)

    read = None
    if reader:
        expected = sorted(expected_state(operations[: HANGS + 1])["orders"])
        missing = reader.missing
        rows = reader.read()
        read = {"missing": missing, "right": rows == expected}
    codes = {}
    if hung and hung.running:
        hung.go_on()
        codes["hung"] = stage.finish(hung)
    # Everybody sends everything again, as after each incident.
    codes["again"] = stage.finish(work("again", operations))
    end = _damage(stage, snapshots_before)
    state = _state(stage)
    truth = expected_state(operations)
    whole = state is not None and digest(state) == digest(truth)

    safe = whole and not interim and not after and not end and (read is None or read["right"])
    outcome = ("deferred" if code == EXIT_DEFERRED else "right") if safe else "wrong"
    mine = [e for e in read_journal(stage.journal) if e["writer"] == "hung"]
    promised = [e["step"] == "confirmed" for e in mine if e["operation"] == "op-0006"]
    left = _unneeded(stage)
    stage.unreadable = end.get("table")
    return [
        verdict(
            stage,
            CLEANED[name],
            "CLEANED",
            name,
            strategy,
            outcome=outcome,
            deferred_because=[
                e["reason"] for e in read_journal(stage.journal) if e["step"] == "deferred"
            ],
            deleted={"files": len(deleted), "bytes": sum(files_before[f] for f in deleted)},
            deleted_names=deleted,
            deleted_before_the_kill=sorted(set(files_before) - set(after_kill)),
            # None: the table cannot even be opened.
            damage={"after_the_kill": interim, "after_cleaning": after, "at_the_end": end},
            reader=read,
            exit_codes=codes,
            hung_was_confirmed=any(promised),
            left_behind=left,
            divergences=None
            if state is None
            else [asdict(d) for d in compare_states(truth, state, RELATIONS)],
            looks=stage.looks,
        )
        | {"evidence": stage}
    ]


# --- judging --------------------------------------------------------------------------------------


def _readable(stage: Stage) -> Inspection | None:
    try:
        return stage.inspect()
    except UNREADABLE:
        return None


def _snapshots(table: Inspection | None) -> dict[str, str]:
    """What each snapshot of the metadata contained, read from its files."""
    return (
        {} if table is None else {s["id"]: digest(table.state(s["id"])) for s in table.snapshots()}
    )


def _damage(stage: Stage, before: dict[str, str]) -> dict:
    """What the metadata promises, and the storage does not have. Empty if all is well.

    First by the names of the files, and then by reading: what a snapshot contained before the
    cleaning, it has to contain afterwards.
    """
    table = _readable(stage)
    if table is None:
        return {"table": "cannot be opened"}
    found: dict = {}
    if missing := table.damage():
        found["missing_files"] = missing
    for snapshot in table.table.snapshots():
        key = str(snapshot.snapshot_id)
        try:
            if key in before and digest(table.state(key)) != before[key]:
                found.setdefault("changed", []).append(key)
        except (*UNREADABLE, ValueError):
            found.setdefault("unreadable", []).append(key)
        except Exception as error:  # DuckDB has an error of its own for a file that is not there
            if "No files found" not in str(error):
                raise
            found.setdefault("unreadable", []).append(key)
    return found


def _state(stage: Stage) -> State | None:
    table = _readable(stage)
    if table is None or table.current in table.damage():
        return None
    return table.state(table.current)


def _files(stage: Stage) -> dict[str, int]:
    directory = Path(catalogs.warehouse(stage.directory)[7:]) / "/".join(IDENTIFIER)
    return {
        path.relative_to(directory).as_posix(): path.stat().st_size
        for path in directory.rglob("*")
        if path.is_file()
    }


def _unneeded(stage: Stage) -> dict | None:
    """Files that nothing refers to at the end. The price of being careful."""
    table = _readable(stage)
    if table is None or table.damage():
        return None
    needed = references(table.table)
    left = {key: path for key, path in stored(table.table).items() if key not in needed}
    return {"files": len(left), "bytes": sum(path.stat().st_size for path in left.values())}
