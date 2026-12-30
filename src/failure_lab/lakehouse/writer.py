"""One writer, in a process of its own. ``python -m failure_lab.lakehouse.writer attempt.json``

It gets commands of the business, plans which rows that means, and commits them to the table. The
strategies share the plan and the library. They differ in what they ask, whom, and when.
"""

import json
import os
import random
import sys
import time
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.expressions import In
from pyiceberg.schema import Schema
from pyiceberg.table import Table, TableProperties, Transaction
from pyiceberg.table.update import AssertCurrentSchemaId
from sqlalchemy import make_url
from sqlalchemy.exc import DBAPIError

from failure_lab.journal import Journal
from failure_lab.lakehouse import observed
from failure_lab.lakehouse.catalogs import IDENTIFIER, SCHEMA
from failure_lab.lakehouse.contention import Limits
from failure_lab.lakehouse.memory import (
    Known,
    Undecided,
    breaches,
    in_ledger,
    recall,
    remember,
)
from failure_lab.lakehouse.observed import ObservedCatalog, Observer, Strike
from failure_lab.lakehouse.registry import Registry
from failure_lab.lakehouse.scenarios import PLANNED, STRATEGIES, VARIANTS, Strategy
from failure_lab.lakehouse.workload import Operation

EXIT_REJECTED, EXIT_UNDECIDED = 5, 6
URI_VARIABLE = "LAKEHOUSE_CATALOG_URI"
RESUBMISSIONS = 10
# PostgreSQL has undone the transaction, and says so: a lock that was not free in time, a statement
# that took too long, a transaction that was idle for too long, a deadlock, a conflict.
UNDONE = {"55P03", "57014", "25P03", "40P01", "40001"}
Row = dict[str, object]
# A property that the owner of a table raises when a value means something else than before. This
# program was built for the first meaning, and for the first schema.
MEANING, BUILT_FOR, FIRST_SCHEMA = "failure-lab.meaning", "1", 0

UNSEEN = "nobody has looked at the table since"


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
    """With the numbers of the columns. ``as_arrow`` of PyIceberg writes them next to the names."""
    return pa.Table.from_pylist(list(rows), schema=SCHEMA.as_arrow())


def for_the_table(columns: str, rows: Iterable[Row], schema: Schema) -> pa.Table:
    """What this program hands over, for a table that may have another schema by now."""
    if columns == "by-name":
        plain = pa.schema([field.remove_metadata() for field in SCHEMA.as_arrow()])
        return pa.Table.from_pylist(list(rows), schema=plain)
    if columns != "contract":
        return as_arrow(rows)
    ours = _names(schema)
    renamed = [{ours.get(name, name): value for name, value in row.items()} for row in rows]
    # What is not in a row stays empty: a column that this program does not know, in a new order.
    return pa.Table.from_pylist(renamed, schema=schema.as_arrow())


def _names(schema: Schema) -> dict[str, str]:
    """Our names for the columns, and what the table calls them. Their numbers never change."""
    now = {field.field_id: field.name for field in schema.fields}
    return {f.name: now[f.field_id] for f in SCHEMA.fields if f.field_id in now}


def published(table: Table, operation: str) -> str | None:
    """The snapshot that this operation created, if it is part of what readers see now.

    Being in the metadata is not enough: after a rollback, a snapshot is there and has no effect.
    """
    known = recall("lineage", table, operation)
    return known.snapshot if known else None


def classify(error: Exception, committing: bool) -> str:
    """What an error says about the commit: ``refused``, ``unreachable``, ``unknown``, ``permanent``

    Only the first and the last one mean that it did not take place.
    """
    if isinstance(error, (CommitFailedException, ValidationException)):
        return "refused"
    if isinstance(error, DBAPIError) and getattr(error.orig, "sqlstate", None) in UNDONE:
        return "refused"
    if committing:
        return "unknown"
    return "unreachable" if isinstance(error, DBAPIError) else "permanent"


class Writer:
    def __init__(
        self, load, strategy: Strategy, marks: Marks, observer: Observer, luck: str = ""
    ) -> None:
        self._load, self._strategy = load, strategy
        self._random = random.Random(luck)  # for the pauses. The same luck, the same pauses
        self._marks, self._observer = marks, observer
        self._committing = False
        # The version of the table that readers saw after a commit of ours had an unknown outcome.
        self._doubt: str | None = None

    def perform(self, operation: Operation) -> None:
        self._observer.begin(operation.id)
        mark = self._marks.get(operation.id) if self._strategy.mark else None
        if mark == "done":
            self._done("noted before")
        elif self._strategy.limits:
            self._within(self._strategy.limits, operation)
        else:
            while not self._attempt(operation, mark):
                pass

    def _attempt(self, operation: Operation, mark: str | None = None) -> bool:
        """Look, plan and commit. False if somebody else was faster, and it has to be done again."""
        table = self._load()
        if self._strategy.identity and (known := self._recall(table, operation)):
            if known.dropped:
                return self._done("not repeated, as decided")
            return self._done("found in the snapshots", snapshot=known.snapshot)
        self._settle(table)
        self._fits(table)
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
            self._committing = True
            self._commit_as_planned(table, operation, plan)
        except (CommitFailedException, ValidationException) as error:
            self._observer.note("conflict", kind=type(error).__name__, reason=str(error))
            if self._strategy.conflict == "plan again":
                return False
            raise Rejected(str(error)) from error
        if self._strategy.mark == "after":
            self._marks.set(operation.id, "done")
        return self._done("committed", effects=plan.effects)

    def _recall(self, table: Table, operation: Operation) -> Known | None:
        memory = self._strategy.memory
        if self._strategy.checked and (found := breaches(memory, table.metadata)):
            raise Undecided(f"the memory of the table cannot be trusted: {'; '.join(found)}")
        return recall(memory, table, operation.id)

    def _fits(self, table: Table) -> None:
        """Whether this program may write to a table like this. Most strategies do not ask."""
        columns, schema = self._strategy.columns, table.schema()
        if columns == "pinned" and schema.schema_id != FIRST_SCHEMA:
            raise Rejected(f"built for schema {FIRST_SCHEMA}, and the table has {schema.schema_id}")
        if columns == "contract":
            now = {field.field_id: field.field_type for field in schema.fields}
            if gone := [f.name for f in SCHEMA.fields if now.get(f.field_id) != f.field_type]:
                raise Rejected(f"the table does not have the column {', '.join(gone)} any more")
            if (meaning := table.properties.get(MEANING)) != BUILT_FOR:
                raise Rejected(f"built for the meaning {BUILT_FOR}, and the table has {meaning}")

    def _within(self, limits: Limits, operation: Operation) -> None:
        """The same with an end, and with pauses. Never says more than it knows."""
        began, attempt, counted, self._doubt = time.monotonic(), 0, 0, None
        while True:
            attempt, self._committing = attempt + 1, False
            try:
                if self._attempt(operation):
                    return
                kind, reason = "refused", "another commit was faster"
            except (Undecided, Rejected):
                raise
            except Exception as error:
                kind = classify(error, self._committing)
                reason = f"{type(error).__name__}: {str(error).splitlines()[0]}"
                if kind == "unknown":
                    self._doubt = UNSEEN
                if kind == "permanent":
                    self._observer.note("failed", kind=kind, reason=reason)
                    raise Rejected(reason) from error
            # A random part of a pause that doubles, so that those who met do not meet again.
            longest = min(limits.longest_pause, limits.first_pause * 2 ** (attempt - 1))
            pause = self._random.uniform(0, longest)
            counted += limits.outages_count or kind == "refused"
            self._observer.note("failed", kind=kind, reason=reason, attempt=attempt, pause=pause)
            if counted >= limits.attempts or time.monotonic() - began + pause > limits.seconds:
                return self._give_up(operation, attempt, reason)
            time.sleep(pause)

    def _settle(self, table: Table) -> None:
        """What became of an attempt whose outcome is unknown, if the table does not have it.

        It could only replace the version that was current when it asked. If the table has moved on
        since somebody looked for the first time, that has failed. Until then it may still succeed.
        """
        if self._doubt == UNSEEN:
            self._doubt = table.metadata_location
        elif self._doubt and self._doubt != table.metadata_location:
            self._observer.note("settled", how="the version that it wanted to replace is gone")
            self._doubt = None

    def _give_up(self, operation: Operation, attempts: int, reason: str) -> None:
        said = f"gave up after {attempts} attempts. The last one: {reason}"
        if self._doubt:
            try:
                table = self._load()
                if known := self._recall(table, operation):
                    self._done("found in the snapshots", snapshot=known.snapshot)
                    return
                self._settle(table)
            except DBAPIError:
                pass  # so it stays in doubt
        if self._doubt:
            raise Undecided(f"{said}. An earlier one may have taken place, or may still do so")
        raise Rejected(said)

    def _done(self, how: str, **details) -> bool:
        self._observer.note("done", how=how, **details)
        return True

    def _rows(self, table: Table, operation: Operation) -> dict[str, Row]:
        """What the plan depends on. Nobody looks before placing an order: it is known to be new."""
        ids = {action.order_id for action in operation.actions if action.kind != "place"}
        if not ids or table.current_snapshot() is None:
            return {}
        if self._strategy.columns == "by-name":
            found = table.scan(row_filter=In("order_id", ids)).to_arrow().to_pylist()
            return {row["order_id"]: {c: row[c] for c in SCHEMA.column_names} for row in found}
        ours = _names(table.schema())
        known = {name: ours_ for ours_, name in ours.items()}
        found = table.scan(row_filter=In(ours["order_id"], ids)).to_arrow().to_pylist()
        everything = self._strategy.columns == "contract"
        rows = [
            {known.get(name, name): v for name, v in row.items() if everything or name in known}
            for row in found
        ]
        return {row["order_id"]: row for row in rows}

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
        memory = self._strategy.memory
        name = remember(memory, table.metadata, operation.id) if self._strategy.identity else {}
        if self._strategy.columns in ("pinned", "contract"):
            with table.transaction() as transaction:
                # A commit of rows only requires the snapshot. There is no public way to ask for
                # more, although the catalogs know this requirement.
                same = AssertCurrentSchemaId(current_schema_id=table.schema().schema_id)
                transaction._stage((), (same,))
                self._write(transaction, operation, plan, name)
        elif memory in ("ledger", "decided"):
            with table.transaction() as transaction:
                self._write(transaction, operation, plan, name)
                transaction.set_properties(in_ledger(transaction.table_metadata, operation.id))
        else:
            self._write(table, operation, plan, name)

    def _write(self, table: Table | Transaction, operation: Operation, plan: Plan, name) -> None:
        schema = table.table_metadata.schema() if isinstance(table, Transaction) else table.schema()
        rows = for_the_table(self._strategy.columns, plan.write, schema)
        by_name = self._strategy.columns == "by-name"
        key = "order_id" if by_name else _names(schema)["order_id"]
        old = In(key, set(plan.remove))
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


def with_timeouts(uri: str, limits: Limits | None) -> str:
    """So that no connection waits for ever, and none makes others wait for ever."""
    url = make_url(uri)
    if limits is None or url.get_backend_name() != "postgresql":
        return uri
    options = {
        "lock_timeout": limits.lock_timeout_ms,
        "statement_timeout": limits.statement_timeout_ms,
        "idle_in_transaction_session_timeout": limits.idle_timeout_ms,
    }
    url = url.update_query_dict(
        {
            "options": " ".join(f"-c {name}={value}" for name, value in options.items()),
            "connect_timeout": str(limits.connect_timeout),
        }
    )
    return url.render_as_string(hide_password=False)


def main(path: str) -> int:
    config = json.loads(Path(path).read_text())
    strategy = (STRATEGIES | VARIANTS)[config["strategy"]]
    journal = Journal(Path(config["journal"]), config["attempt"], {"writer": config["writer"]})
    strike = Strike(**config["strike"]) if config["strike"] else None
    observer = observed.watch(Observer(journal, strike))
    observer.note("started", pid=os.getpid())
    catalog = ObservedCatalog(
        config["catalog"],
        **{
            "uri": with_timeouts(os.environ[URI_VARIABLE], strategy.limits),
            "warehouse": config["warehouse"],
            "init_catalog_tables": "false",
            "py-io-impl": f"{observed.__name__}.{observed.ObservedFileIO.__name__}",
        },
    )
    wanted = table_properties(strategy)
    if not wanted.items() <= catalog.load_table(IDENTIFIER).properties.items():
        raise SystemExit(f"{config['strategy']} is only right for a table with {wanted}")
    writer = Writer(
        lambda: catalog.load_table(IDENTIFIER),
        strategy,
        Marks(Path(config["marks"])),
        observer,
        f"{config.get('luck')} {config['writer']} {config['attempt']}",
    )
    registry = Registry(catalog) if config.get("register") else None
    me = f"{config['writer']}-{config['attempt']}"
    try:
        for value in config["operations"]:
            operation = Operation.from_dict(value)
            if registry:
                registry.enter(me, "writer", operation.id)
            writer.perform(operation)
            if registry:
                registry.leave(me)
    except Rejected as error:
        observer.note("rejected", reason=str(error))
        return EXIT_REJECTED
    except Undecided as error:
        observer.note("undecided", reason=str(error))
        return EXIT_UNDECIDED
    observer.note("finished")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
