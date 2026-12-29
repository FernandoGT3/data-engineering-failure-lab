"""One writer, in a process of its own. ``python -m failure_lab.lakehouse.writer attempt.json``

It gets commands of the business, plans which rows that means, and commits them to the table. The
strategies share the plan and the library. They differ in what they ask, whom, and when.
"""

import json
import os
import sys
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.expressions import In
from pyiceberg.table import Table, TableProperties
from pyiceberg.table.snapshots import ancestors_of

from failure_lab.journal import Journal
from failure_lab.lakehouse import observed
from failure_lab.lakehouse.catalogs import IDENTIFIER, SCHEMA
from failure_lab.lakehouse.observed import ObservedCatalog, Observer, Strike
from failure_lab.lakehouse.scenarios import PLANNED, STRATEGIES, Strategy
from failure_lab.lakehouse.workload import Operation

EXIT_REJECTED = 5
URI_VARIABLE = "LAKEHOUSE_CATALOG_URI"
OPERATION_ID = "failure-lab.operation-id"  # in the summary of a snapshot
RESUBMISSIONS = 10
Row = dict[str, object]


class Rejected(Exception):
    """The writer knows that the operation is not in the table, and gives up."""


@dataclass
class Plan:
    """Which rows go, which come, and which orders that affects."""

    remove: list[str] = field(default_factory=list)
    write: list[Row] = field(default_factory=list)
    effects: list[str] = field(default_factory=list)


def make_plan(operation: Operation, rows: dict[str, Row]) -> Plan:
    """The rules of the business, for the rows as they are now. ``reference.py`` has its own."""
    plan = Plan()
    for action in operation.actions:
        row = rows.get(action.order_id)
        if action.kind == "place" or (action.kind == "register" and row is None):
            new = {"status": "paid" if action.prepaid else "open", "version": 1}
            day = date.fromisoformat(action.order_date)
            new |= {"order_id": action.order_id, "amount_cents": action.amount_cents}
            plan.write.append(new | {"order_date": day})
        elif row is None or action.kind == "register":
            continue
        elif action.kind == "remove":
            plan.remove.append(action.order_id)
        else:
            if action.kind == "reprice":
                changed = {"amount_cents": row["amount_cents"] + action.amount_cents}
            elif row["status"] == "open":
                changed = {"status": "paid" if action.kind == "pay" else "cancelled"}
            else:
                continue
            plan.remove.append(action.order_id)
            plan.write.append(row | changed | {"version": row["version"] + 1})
        plan.effects.append(action.order_id)
    return plan


class Marks:
    """The notes of a writer, in a file of its own. Not a part of any commit, and that is the point.

    The file itself is replaced as a whole, so it is never half written.
    """

    def __init__(self, path: Path) -> None:
        self._path = path
        self._marks = json.loads(path.read_text()) if path.exists() else {}

    def get(self, operation: str) -> str | None:
        return self._marks.get(operation)

    def set(self, operation: str, mark: str) -> None:
        self._marks[operation] = mark
        new = self._path.with_suffix(".new")
        with new.open("w") as file:
            json.dump(self._marks, file)
            file.flush()
            os.fsync(file.fileno())
        new.replace(self._path)


def as_arrow(rows: Iterable[Row]) -> pa.Table:
    return pa.Table.from_pylist(list(rows), schema=SCHEMA.as_arrow())


def published(table: Table, operation: str) -> str | None:
    """The snapshot that this operation created, if it is part of what readers see now.

    Being in the metadata is not enough: after a rollback, a snapshot is there and has no effect.
    """
    for snapshot in ancestors_of(table.current_snapshot(), table.metadata):
        if snapshot.summary.additional_properties.get(OPERATION_ID) == operation:
            return str(snapshot.snapshot_id)
    return None


class Writer:
    def __init__(self, load, strategy: Strategy, marks: Marks, observer: Observer) -> None:
        self._load, self._strategy = load, strategy
        self._marks, self._observer = marks, observer

    def perform(self, operation: Operation) -> None:
        self._observer.begin(operation.id)
        mark = self._marks.get(operation.id) if self._strategy.mark else None
        if mark == "done":
            return self._done("noted before")
        while True:
            table = self._load()
            if self._strategy.identity and (snapshot := published(table, operation.id)):
                return self._done("found in the snapshots", snapshot=snapshot)
            plan = make_plan(operation, self._rows(table, operation))
            if mark == "began" and self._seems_done(table, plan):
                self._marks.set(operation.id, "done")
                return self._done(f"found in the {self._strategy.doubt}")
            if self._strategy.mark:
                before = self._strategy.mark == "before"
                self._marks.set(operation.id, "done" if before else "began")
            self._observer.note("planned", planned_for=_current(table), effects=plan.effects)
            self._observer.reach(PLANNED)
            if not plan.effects:
                return self._done("nothing to do", effects=[])
            try:
                self._commit_as_planned(table, operation, plan)
            except (CommitFailedException, ValidationException) as error:
                self._observer.note("conflict", kind=type(error).__name__, reason=str(error))
                if self._strategy.conflict == "plan again":
                    continue
                raise Rejected(str(error)) from error
            if self._strategy.mark == "after":
                self._marks.set(operation.id, "done")
            return self._done("committed", effects=plan.effects)

    def _done(self, how: str, **details) -> None:
        self._observer.note("done", how=how, **details)

    def _rows(self, table: Table, operation: Operation) -> dict[str, Row]:
        """What the plan depends on. Nobody looks before placing an order: it is known to be new."""
        ids = {action.order_id for action in operation.actions if action.kind != "place"}
        if not ids or table.current_snapshot() is None:
            return {}
        found = table.scan(row_filter=In("order_id", ids)).to_arrow().to_pylist()
        return {row["order_id"]: row for row in found}

    def _seems_done(self, table: Table, plan: Plan) -> bool:
        """For an operation that began: whether the rows that it would write are there already."""
        if self._strategy.doubt == "redo":
            return False
        if self._strategy.doubt == "table":
            there = table.scan().to_arrow()
        else:
            data = table.location().removeprefix("file://") + "/data/*.parquet"
            there = duckdb.sql(f"select * from read_parquet('{data}')").to_arrow_table()
        known = {tuple(row[name] for name in SCHEMA.column_names) for row in there.to_pylist()}
        return all(tuple(row[name] for name in SCHEMA.column_names) in known for row in plan.write)

    def _commit_as_planned(self, table: Table, operation: Operation, plan: Plan) -> None:
        if self._strategy.fresh_handle:
            table = self._load()
        for left in reversed(range(RESUBMISSIONS)):
            try:
                return self._commit(table, operation, plan)
            except (CommitFailedException, ValidationException) as error:
                if self._strategy.conflict != "resubmit" or not left:
                    raise
                self._observer.note("conflict", kind=type(error).__name__, reason=str(error))
                table = self._load()

    def _commit(self, table: Table, operation: Operation, plan: Plan) -> None:
        name = {OPERATION_ID: operation.id} if self._strategy.identity else {}
        rows, old = as_arrow(plan.write), In("order_id", set(plan.remove))
        if plan.remove and self._strategy.split:
            table.delete(old, snapshot_properties=name)
            if plan.write:
                table.append(rows, snapshot_properties=name)
        elif plan.remove and plan.write:
            table.overwrite(rows, overwrite_filter=old, snapshot_properties=name)
        elif plan.remove:
            table.delete(old, snapshot_properties=name)
        elif {action.kind for action in operation.actions} == {"register"} and _library(
            self._strategy
        ):
            # What PyIceberg has for "insert if it is not there".
            table.upsert(rows, when_matched_update_all=False, snapshot_properties=name)
        else:
            table.append(rows, snapshot_properties=name)


def _library(strategy: Strategy) -> bool:
    return strategy.conflict == "library" and not strategy.fresh_handle


def _current(table: Table) -> str | None:
    snapshot = table.current_snapshot()
    return None if snapshot is None else str(snapshot.snapshot_id)


def table_properties(strategy: Strategy) -> dict[str, str]:
    """``conditional`` decides itself what a refused commit means, so the library must not retry."""
    if strategy.conflict == "plan again":
        return {TableProperties.COMMIT_NUM_RETRIES: "0"}
    return {}


def main(path: str) -> int:
    config = json.loads(Path(path).read_text())
    journal = Journal(Path(config["journal"]), config["attempt"], {"writer": config["writer"]})
    strike = Strike(**config["strike"]) if config["strike"] else None
    observer = observed.watch(Observer(journal, strike))
    observer.note("started", pid=os.getpid())
    catalog = ObservedCatalog(
        config["catalog"],
        **{
            "uri": os.environ[URI_VARIABLE],
            "warehouse": config["warehouse"],
            "init_catalog_tables": "false",
            "py-io-impl": f"{observed.__name__}.{observed.ObservedFileIO.__name__}",
        },
    )
    strategy = STRATEGIES[config["strategy"]]
    wanted = table_properties(strategy)
    if not wanted.items() <= catalog.load_table(IDENTIFIER).properties.items():
        raise SystemExit(f"{config['strategy']} is only right for a table with {wanted}")
    writer = Writer(
        lambda: catalog.load_table(IDENTIFIER), strategy, Marks(Path(config["marks"])), observer
    )
    try:
        for value in config["operations"]:
            writer.perform(Operation.from_dict(value))
    except Rejected as error:
        observer.note("rejected", reason=str(error))
        return EXIT_REJECTED
    observer.note("finished")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
