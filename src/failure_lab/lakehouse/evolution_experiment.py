"""F18 for real: the owner of a table changes it, and everybody else goes on.

The owner works in the process of the experiment, and every application in one of its own. What the
table contains afterwards is judged by the independent reader, by the numbers of the columns,
against what the business meant. Neither of them knows how a writer finds its columns.
"""

import json
import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
from pyiceberg.expressions import And, EqualTo
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform, IdentityTransform, MonthTransform
from pyiceberg.types import (
    BinaryType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    StringType,
)

from failure_lab.lakehouse import catalogs, recovery
from failure_lab.lakehouse.catalogs import IDENTIFIER
from failure_lab.lakehouse.cleaning import WINDOW
from failure_lab.lakehouse.evolution import CHANGED, LATER, PARTITIONED, READ, READERS, WRITTEN
from failure_lab.lakehouse.history_experiment import GOOD, TAKEN_BACK, verdict
from failure_lab.lakehouse.independent import Reading
from failure_lab.lakehouse.maintenance import make_disposable
from failure_lab.lakehouse.memory import AGAIN, declared
from failure_lab.lakehouse.reference import expected_state
from failure_lab.lakehouse.registry import Registry
from failure_lab.lakehouse.scenarios import DATA, METADATA, PLANNED, STRATEGIES, VARIANTS, Options
from failure_lab.lakehouse.stage import Stage
from failure_lab.lakehouse.tables import digest
from failure_lab.lakehouse.workload import Action, Operation, one_after_the_other
from failure_lab.lakehouse.writer import BUILT_FOR, EXIT_REJECTED, MEANING, table_properties
from failure_lab.validation import State

Rows = list[dict[int, object]]  # each value under the number of its column
ORDER, STATUS, AMOUNT, DAY, VERSION, NEW = range(1, 7)
SHIPPING = 490  # what an amount includes, once its meaning has changed


# --- what the owner does --------------------------------------------------------------------------


def add_channel(table: Table) -> None:
    with table.update_schema() as change:
        change.add_column("channel", StringType())


def fill_channel(table: Table) -> None:
    """With whole rows, in one commit. This is what somebody else may overwrite later."""
    add_channel(table)
    _rewrite(table, lambda row: row | {NEW: channel_of(row[ORDER])})


def channel_of(order: object) -> str:
    return ("shop", "web")[int(str(order)[-1]) % 2]


def rename_amount(table: Table) -> None:
    with table.update_schema() as change:
        change.rename_column("amount_cents", "net_cents")


def reuse_amount(table: Table) -> None:
    """``amount_cents`` is the amount with tax from now on, and the old one has another name."""
    rename_amount(table)
    with table.update_schema() as change:
        change.add_column("amount_cents", LongType())
    _rewrite(table, lambda row: row | {NEW: with_tax(row[AMOUNT])})


def with_tax(amount: object) -> int:
    return int(amount) * 119 // 100


def reuse_optional_amount(table: Table) -> None:
    with table.update_schema() as change:
        change.make_column_optional("amount_cents")
    reuse_amount(table)


def remove_version(table: Table) -> None:
    with table.update_schema() as change:
        change.delete_column("version")


def raise_meaning(table: Table) -> None:
    with table.transaction() as transaction:
        transaction.set_properties({MEANING: "2"})


def raise_meaning_with_a_fence(table: Table) -> None:
    with table.transaction() as transaction:
        transaction.set_properties({MEANING: "2"})
        transaction.append(table.schema().as_arrow().empty_table())


def somebody_commits(table: Table) -> None:
    table.append(table.schema().as_arrow().empty_table())


def partition_by(*columns: str, without: tuple[str, ...] = ()) -> Callable[[Table], None]:
    def change(table: Table) -> None:
        with table.update_spec() as spec:
            for name in without:
                spec.remove_field(name)
            for column in columns:
                spec.add_identity(column)

    return change


def one_after_another(*steps: Callable[[Table], None]) -> Callable[[Table], None]:
    def all_of_them(table: Table) -> None:
        for step in steps:
            step(table)
            table.refresh()

    return all_of_them


def _rewrite(table: Table, change: Callable[[dict], dict]) -> None:
    table.refresh()
    table.overwrite(_arrow(table, [change(row) for row in contents(table)]))


def _arrow(table: Table, rows: Rows) -> pa.Table:
    names = {field.field_id: field.name for field in table.schema().fields}
    named = [
        {names[number]: value for number, value in row.items() if number in names} for row in rows
    ]
    return pa.Table.from_pylist(named, schema=table.schema().as_arrow())


# --- judging --------------------------------------------------------------------------------------


def contents(table: Table) -> Rows:
    """What readers see now, under the numbers of the columns. PyIceberg is not asked."""
    found = Reading(table.metadata_location)
    if found.current is None:
        return []
    numbers = [column.number for column in found.schemas[found.schema]]
    rows = found.rows(found.current, found.schema) or []
    return [dict(zip(numbers, row, strict=True)) for row in rows]


def as_rows(state: State) -> Rows:
    return [dict(zip(range(1, 6), row, strict=True)) for row in state["orders"]]


def same(one: Rows, other: Rows) -> bool:
    return _sorted(one) == _sorted(other)


def _sorted(rows: Rows) -> list[str]:
    return sorted(repr(sorted(row.items())) for row in rows)


def differing(meant: Rows, found: Rows) -> dict:
    """How many rows are not as they were meant, with one of them as an example."""
    wanted, there = _sorted(meant), _sorted(found)
    wrong = [row for row in found if repr(sorted(row.items())) not in set(wanted)]
    example = min(wrong, key=lambda row: str(row.get(ORDER)), default=None)
    known = {row.get(ORDER): row for row in meant}
    return {
        "expected": len(wanted),
        "observed": len(there),
        "not_as_meant": len(wrong),
        "example": example
        and {"observed": _text(example), "meant": _text(known.get(example.get(ORDER)))},
    }


def _text(row: dict | None) -> dict | None:
    return row and {str(number): str(value) for number, value in sorted(row.items())}


def shape(table: Table) -> dict:
    """Which schemas and partitions the table knows, and which of them each snapshot used."""
    found = Reading(table.metadata_location)
    chain = found.ancestors
    return {
        "schemas": {
            i: [
                {"id": c.number, "name": c.name, "type": c.type.lower(), "required": c.required}
                for c in columns
            ]
            for i, columns in found.schemas.items()
        },
        "schema": found.schema,
        "specs": {
            i: [
                {"column": f["source-id"], "name": f["name"], "how": f["transform"]} for f in fields
            ]
            for i, fields in found.specs.items()
        },
        "spec": found.spec,
        "snapshots": [
            {
                "id": i,
                "parent": s.parent,
                "operation": s.operation,
                "schema": s.schema,
                "current": i == found.current,
                "ancestor": i in chain,
                "files_by_spec": _count(file.spec for file in (found.files[i] or {}).values()),
            }
            for i, s in found.snapshots.items()
        ],
    }


def _count(specs) -> dict[int, int]:
    counts: dict[int, int] = {}
    for spec in specs:
        counts[spec] = counts.get(spec, 0) + 1
    return dict(sorted(counts.items()))


def _reason(output: str) -> str | None:
    """The last line of a traceback, without the place where the lab was run."""
    lines = [line for line in output.strip().splitlines() if line and not line.startswith(" ")]
    return lines[-1].partition("file://")[0][:200] if lines else None


def _stage(title: str, strategy: str, kind: str, root: Path, more: dict | None = None) -> Stage:
    properties = table_properties((STRATEGIES | VARIANTS)[strategy]) if strategy else {}
    return Stage(title, strategy or "none", kind, root, properties | (more or {}))


# --- an old application goes on -------------------------------------------------------------------


@dataclass(frozen=True)
class Turn:
    """What the owner does, and what the table should say about it afterwards."""

    owner: Callable[[Table], None]
    rows: Callable[[dict], dict]  # of what was there before
    # Of an order that comes afterwards. The application cannot know everything that it should.
    new: Callable[[dict], dict] | None = None
    point: str | None = None  # where the application is, when the owner acts


_ADDED = Turn(add_channel, lambda row: row | {NEW: None})
_FILLED = Turn(fill_channel, lambda row: row | {NEW: channel_of(row[ORDER])})
_RENAMED = Turn(rename_amount, dict)
_REUSED = Turn(
    reuse_amount, lambda row: row | {NEW: with_tax(row[AMOUNT])}, lambda row: row | {NEW: None}
)


def _with_shipping(row: dict) -> dict:
    return row | {AMOUNT: row[AMOUNT] + SHIPPING}


TURNS = {
    "column-added": _ADDED,
    "column-added-then-change": _FILLED,
    "renamed": _RENAMED,
    "name-reused": _REUSED,
    "name-reused-optional": Turn(reuse_optional_amount, _REUSED.rows, _REUSED.new),
    "removed": Turn(remove_version, lambda row: {k: v for k, v in row.items() if k != VERSION}),
    "meaning-changed": Turn(raise_meaning, dict, _with_shipping),
    # Without the rewriting of the old rows, which would be a commit of rows by itself.
    "name-reused-under-way": Turn(
        one_after_another(
            rename_amount,
            lambda table: table.update_schema().add_column("amount_cents", LongType()).commit(),
        ),
        lambda row: row | {NEW: None},
        point=PLANNED,
    ),
    "name-reused-and-refused": Turn(_REUSED.owner, _REUSED.rows, _REUSED.new, PLANNED),
    "meaning-changed-under-way": Turn(raise_meaning, dict, _with_shipping, PLANNED),
    "meaning-changed-with-a-fence": Turn(raise_meaning_with_a_fence, dict, _with_shipping, PLANNED),
}


def written(name: str, strategy: str, options: Options, kind: str, root: Path) -> list[dict]:
    turn = TURNS[name]
    stage = _stage(f"{name}--{strategy}", strategy, kind, root, {MEANING: BUILT_FOR})
    operations = one_after_the_other(options.seed, options.orders)
    before, todo = operations[:GOOD], operations[GOOD + name.endswith("then-change")]
    old, new = expected_state(before), expected_state([*before, todo])
    known = {row[0] for row in old["orders"]}
    without = [turn.rows(row) for row in as_rows(old)]
    meant = [
        (turn.new or turn.rows)(row) if row[ORDER] not in known else turn.rows(row)
        for row in as_rows(new)
    ]
    end = _go_on(stage, before, todo, turn, without)
    outcome = _outcome(stage, end, meant, without)
    return [_result(stage, WRITTEN, "WRITTEN", name, strategy, outcome, end, meant, without)]


def _go_on(stage: Stage, before: list, todo: Operation, turn: Turn, without: Rows) -> dict:
    """The application, the owner, and the application again, before or after its look."""
    table = lambda: stage.catalog.load_table(IDENTIFIER)  # noqa: E731
    stage.check("the writer failed", stage.finish(stage.start("writer", before)) == 0)
    if turn.point:
        strike = {"operation": todo.id, "point": turn.point, "how": "freeze"}
        late = stage.start("late", [todo], strike)
        late.wait_until_frozen()
        turn.owner(table())
    else:
        turn.owner(table())
        late = stage.start("late", [todo])
    changed = table().metadata_location if turn.point else None
    stage.check("the owner broke it", not turn.point or same(contents(table()), without))
    if turn.point:
        late.go_on()
    code = stage.finish(late)
    return {
        "code": code,
        "found": contents(table()),
        "untouched": changed is None or changed == table().metadata_location,
        "reason": _reason(late.output()) if code not in (0, EXIT_REJECTED) else None,
    }


def _outcome(stage: Stage, end: dict, meant: Rows, without: Rows) -> str:
    match end["code"]:
        case 0:
            return "right" if same(end["found"], meant) else "wrong"
        case code if code == EXIT_REJECTED:
            return "rejected" if same(end["found"], without) else "wrong"
        case 1:
            return "failed" if same(end["found"], without) and end["untouched"] else "wrong"
    stage.check(f"the writer ended with {end['code']}", False)
    return "wrong"


def _result(stage, trials, family, name, strategy, outcome, end, meant, without, **more) -> dict:
    table = stage.catalog.load_table(IDENTIFIER)
    told = [
        entry.get("reason")
        for line in stage.journal.read_text().splitlines()
        if (entry := json.loads(line))["step"] in ("rejected", "conflict")
    ]
    return verdict(
        stage,
        trials[name],
        family,
        name,
        strategy,
        outcome=outcome,
        rows=differing(meant if end["code"] == 0 else without, end["found"]),
        reasons=[reason for reason in [*told, end["reason"]] if reason],
        shape=shape(table),
        snapshots=stage.inspect().snapshots(),
        **more,
    ) | {"evidence": stage}


# --- partitions change ----------------------------------------------------------------------------

_BY_DAY = Turn(partition_by("order_date"), dict)
_SWAP = "a name that nobody uses"


def _partition_with_a_name(table: Table) -> None:
    """``add_identity`` gives it the name of the column. Then PyIceberg refuses the exchange."""
    with table.update_spec() as spec:
        spec.add_field("status", IdentityTransform(), "by_status")


def _exchange_names(table: Table) -> None:
    """The status and the order get the name of the other one."""
    with table.transaction() as transaction:
        for old, new in (("order_id", _SWAP), ("status", "order_id"), (_SWAP, "status")):
            with transaction.update_schema() as change:
                change.rename_column(old, new)


def _rename_status(table: Table) -> None:
    with table.update_schema() as change:
        change.rename_column("status", "payment")


PARTITION_TURNS = {
    "changed-before": _BY_DAY,
    "changed-under-way": Turn(_BY_DAY.owner, dict, point=PLANNED),
    "refined-and-repeated": Turn(
        one_after_another(
            add_channel, partition_by("channel", without=("status",)), somebody_commits
        ),
        lambda row: row | {NEW: None},
        point=DATA,
    ),
    "introduced-and-repeated": Turn(
        one_after_another(_BY_DAY.owner, somebody_commits), dict, point=DATA
    ),
    "partition-renamed": Turn(_rename_status, dict),
    "names-exchanged": Turn(_exchange_names, dict),
}
FROM_THE_START = {
    "refined-and-repeated": partition_by("status"),
    "partition-renamed": partition_by("status"),
    "names-exchanged": _partition_with_a_name,
}


def partitioned(name: str, strategy: str, options: Options, kind: str, root: Path) -> list[dict]:
    turn = PARTITION_TURNS[name]
    stage = _stage(f"{name}--{strategy}", strategy, kind, root, {MEANING: BUILT_FOR})
    if name in FROM_THE_START:
        FROM_THE_START[name](stage.catalog.load_table(IDENTIFIER))
    operations = one_after_the_other(options.seed, options.orders)
    before, todo = operations[:GOOD], operations[GOOD]
    without = [turn.rows(row) for row in as_rows(expected_state(before))]
    meant = [turn.rows(row) for row in as_rows(expected_state([*before, todo]))]
    end = _go_on(stage, before, todo, turn, without)
    outcome = _outcome(stage, end, meant, without)
    questions = _one_partition_at_a_time(stage, meant if end["code"] == 0 else without)
    if outcome == "right" and not all(q["right"] for q in questions):
        outcome = "wrong"  # the rows are there, and whoever asks for some of them does not get them
    if outcome == "wrong":
        stage.differs = {"partitions"}
    return [
        _result(
            stage,
            PARTITIONED,
            "PARTITIONED",
            name,
            strategy,
            outcome,
            end,
            meant,
            without,
            questions=questions,
        )
    ]


def _one_partition_at_a_time(stage: Stage, truth: Rows) -> list[dict]:
    """PyIceberg skips files whose partition does not fit the question. Is it right to do so?"""
    table = stage.catalog.load_table(IDENTIFIER)
    fields = {f.source_id for spec in table.specs().values() for f in spec.fields}
    found = []
    for number in sorted(fields):
        name = table.schema().find_column_name(number)
        for value in sorted({row[number] for row in truth} - {None}):
            rows = table.scan(row_filter=EqualTo(name, value)).to_arrow()
            wanted = sum(row[number] == value for row in truth)
            found.append(
                {"where": name, "is": str(value), "rows": len(rows), "expected": wanted}
                | {"right": len(rows) == wanted}
            )
    return found


# --- who reads what -------------------------------------------------------------------------------

DAYS = [date(2026, 1, day) for day in range(5, 10)]


def some_orders(options: Options, part: int) -> Rows:
    """Two for each day, one of them paid, so that every part has an answer to every question."""
    luck = random.Random(f"{options.seed} {part}")
    return [
        {
            ORDER: f"ord-{part}{number}{paid:d}",
            STATUS: "paid" if paid else "open",
            AMOUNT: luck.randrange(1_000, 50_000),
            DAY: day,
            VERSION: 1,
        }
        for number, day in enumerate(DAYS)
        for paid in (True, False)
    ]


def _add(table: Table, rows: Rows) -> None:
    table.refresh()
    table.append(_arrow(table, rows))
    table.refresh()


def _change_columns(name: str, table: Table, options: Options) -> Rows:
    """Rows from before and after one change. Returns what the table should say about all."""
    old, new = some_orders(options, 1), some_orders(options, 2)
    match name:
        case "column-added":
            _add(table, old)
            add_channel(table)
            new = [row | {NEW: channel_of(row[ORDER])} for row in new]
            _add(table, new)
            return [row | {NEW: None} for row in old] + new
        case "renamed":
            _add(table, old)
            rename_amount(table)
            _add(table, new)
        case "reordered":
            _add(table, old)
            with table.update_schema() as change:
                change.move_before("version", "amount_cents")
                change.move_after("amount_cents", "order_date")
            _add(table, new)
        case "name-reused":
            _add(table, old)
            remove_version(table)
            with table.update_schema() as change:
                change.add_column("version", LongType(), doc="of the program that wrote the order")
            new = [{k: v for k, v in row.items() if k != VERSION} | {NEW: 7} for row in new]
            _add(table, new)
            return [
                {k: v for k, v in row.items() if k != VERSION} | {NEW: None} for row in old
            ] + new
        case "widened":
            with table.update_schema() as change:
                change.add_column("points", IntegerType())
            old = [row | {NEW: 2**31 - 1 - n} for n, row in enumerate(old)]
            _add(table, old)
            with table.update_schema() as change:
                change.update_column("points", LongType())
            new = [row | {NEW: 2**31 + n} for n, row in enumerate(new)]
            _add(table, new)
        case "partitions-changed":
            last = some_orders(options, 3)
            _add(table, old)
            partition_by("status")(table)
            _add(table, new)
            partition_by("order_date", without=("status",))(table)
            _add(table, last)
            return old + new + last
    return old + new


def read(name: str, options: Options, kind: str, root: Path) -> list[dict]:
    stage = _stage(name, "", kind, root)
    table = stage.catalog.load_table(IDENTIFIER)
    meant = _change_columns(name, table, options)
    table.refresh()
    reading = Reading(table.metadata_location)
    files = sorted(str(reading.root / path) for path in reading.files[reading.current])
    by_day = name == "partitions-changed"
    day = DAYS[2]
    truth = _revenue(meant, day) if by_day else meant
    results = []
    for reader in READ[name].expected:
        reason, answer = None, None
        try:
            ask = _READERS[reader]
            answer = ask(table, files, day if by_day else None)
            right = answer == truth if by_day else same(answer, truth)
        except Exception as error:
            reason, right = f"{type(error).__name__}: {str(error).splitlines()[0][:160]}", None
        outcome = "failed" if right is None else "right" if right else "wrong"
        said = {"answer": answer, "truth": truth} if by_day else differing(meant, answer or [])
        results.append(
            verdict(
                stage,
                READ[name],
                "READ",
                name,
                reader,
                outcome=outcome,
                description=READERS[reader],
                rows=said,
                reasons=[reason] if reason else [],
                shape=shape(table),
                snapshots=stage.inspect().snapshots(),
            )
            | {"evidence": stage}
        )
    return results


def _revenue(rows: Rows, day: date) -> int:
    return sum(row[AMOUNT] for row in rows if row[DAY] == day and row[STATUS] == "paid")


def _by_position(table: Table, files: list[str], day: date | None) -> Rows:
    numbers = [field.field_id for field in table.schema().fields]
    found = []
    for file in files:
        rows = _ask("from read_parquet($file, hive_partitioning = false)", {"file": file})
        found += [dict.fromkeys(numbers) | dict(zip(numbers, row, strict=False)) for row in rows]
    return found


def _by_name(table: Table, files: list[str], day: date | None) -> Rows | int:
    columns = {field.name: field.field_id for field in table.schema().fields}
    source = "read_parquet($files, union_by_name = true, hive_partitioning = false)"
    if day:
        return _paid(source, {"files": files, "day": day})
    rows = _ask(f"select {', '.join(columns)} from {source}", {"files": files})
    return [dict(zip(columns.values(), row, strict=True)) for row in rows]


def _by_directory(table: Table, files: list[str], day: date) -> int:
    """Takes the names of the directories for a part of the format, as in Hive."""
    data = table.location().removeprefix("file://") + "/data"
    pattern = f"{data}/order_date={day}/*.parquet"
    return _paid("read_parquet($files)", {"files": pattern, "day": day})


def _paid(source: str, values: dict) -> int:
    question = f"""select coalesce(sum(amount_cents), 0)::bigint from {source}
                   where order_date = $day and status = 'paid'"""
    return _ask(question, values)[0][0]


def _ask(question: str, values: dict) -> list[tuple]:
    """In a database of its own. Several experiments ask at the same time."""
    with duckdb.connect(config={"threads": 1}) as db:
        return db.execute(question, values).fetchall()


def _by_id(table: Table, files: list[str], day: date | None) -> Rows | int:
    rows = contents(table)
    return _revenue(rows, day) if day else rows


def _by_pyiceberg(table: Table, files: list[str], day: date | None) -> Rows | int:
    if day:
        wanted = And(EqualTo("order_date", day), EqualTo("status", "paid"))
        return sum(table.scan(row_filter=wanted).to_arrow()["amount_cents"].to_pylist())
    return _scan(table)


def _scan(table: Table) -> Rows:
    numbers = {field.name: field.field_id for field in table.schema().fields}
    rows = table.scan().to_arrow().to_pylist()
    return [{numbers[name]: value for name, value in row.items()} for row in rows]


_READERS = {
    "by-position": _by_position,
    "by-name": _by_name,
    "by-directory": _by_directory,
    "by-id": _by_id,
    "pyiceberg": _by_pyiceberg,
}


# --- what can be changed --------------------------------------------------------------------------


@dataclass(frozen=True)
class Attempt:
    """One change, by the owner alone. Values are those of an additional column, before and after"""

    act: Callable[[Table], None]
    column: object = None  # the type of the additional column
    value: object = None
    value_afterwards: object = None
    as_it_was: Callable[[object], object] = lambda value: value  # for a type that writes it anew
    prepare: Callable[[Table], None] | None = None  # before there are rows
    between: Callable[[Table], None] | None = None  # when there are some


def _schema(change: Callable) -> Callable[[Table], None]:
    def act(table: Table) -> None:
        with table.update_schema() as update:
            change(update)

    return act


def _wider(new) -> Callable[[Table], None]:
    return _schema(lambda update: update.update_column("extra", new))


def _spec(change: Callable) -> Callable[[Table], None]:
    def act(table: Table) -> None:
        with table.update_spec() as update:
            change(update)

    return act


def _by_month(update) -> None:
    update.add_field("order_date", MonthTransform(), "month")


ATTEMPTS = {
    "add-optional": Attempt(add_channel, value_afterwards="web"),
    "add-required": Attempt(
        _schema(lambda update: update.add_column("channel", StringType(), required=True)),
        value_afterwards="web",
    ),
    "add-required-with-default": Attempt(
        _schema(
            lambda update: update.add_column(
                "channel", StringType(), required=True, default_value="shop"
            )
        ),
        value_afterwards="web",
    ),
    "rename": Attempt(rename_amount),
    "rename-to-taken": Attempt(_schema(lambda u: u.rename_column("amount_cents", "version"))),
    "reorder": Attempt(_schema(lambda update: update.move_first("version"))),
    "remove": Attempt(remove_version),
    "remove-and-add-again": Attempt(
        one_after_another(
            remove_version, _schema(lambda update: update.add_column("version", LongType()))
        ),
        value_afterwards=7,
    ),
    "remove-key": Attempt(_schema(lambda update: update.delete_column("order_id"))),
    "remove-partition-source": Attempt(
        _schema(lambda update: update.delete_column("status")), prepare=partition_by("status")
    ),
    "remove-old-partition-source": Attempt(
        _schema(lambda update: update.delete_column("status")),
        prepare=partition_by("status"),
        between=partition_by(without=("status",)),
    ),
    "to-optional": Attempt(_schema(lambda update: update.make_column_optional("version"))),
    "to-required": Attempt(
        _schema(lambda update: update.update_column("extra", required=True)), StringType(), "x", "y"
    ),
    "int-to-long": Attempt(_wider(LongType()), IntegerType(), 2**31 - 1, 2**40),
    "float-to-double": Attempt(_wider(DoubleType()), FloatType(), 0.5, 0.1),
    "more-digits": Attempt(
        _wider(DecimalType(12, 2)), DecimalType(10, 2), Decimal("99.99"), Decimal("9999999999.99")
    ),
    "long-to-int": Attempt(_wider(IntegerType()), LongType(), 1, 2),
    "long-to-string": Attempt(_wider(StringType()), LongType(), 1, "2"),
    "fewer-decimals": Attempt(
        _wider(DecimalType(10, 2)), DecimalType(10, 4), Decimal("1.2345"), Decimal("1.23")
    ),
    "string-to-binary": Attempt(
        _wider(BinaryType()), StringType(), "text", b"\x00\xff", as_it_was=str.encode
    ),
    "partition-by-month": Attempt(_spec(_by_month)),
    "month-to-day": Attempt(
        _spec(lambda u: u.remove_field("month").add_field("order_date", DayTransform(), "day")),
        between=_spec(_by_month),  # nobody can write to it, see partition-by-month
    ),
    "partition-as-before": Attempt(
        one_after_another(partition_by("status"), partition_by("order_date", without=("status",))),
        prepare=one_after_another(
            partition_by("order_date"), partition_by(without=("order_date",))
        ),
    ),
    "month-and-day-at-once": Attempt(
        _spec(
            lambda update: update.add_field("order_date", MonthTransform(), "month").add_field(
                "order_date", DayTransform(), "day"
            )
        )
    ),
}
# The specification of format 2: no default values, and only three ways to make a type wider.
BEYOND = {"add-required-with-default", "string-to-binary"}
# The independent reader keeps to it. It does not open the first table, nor the column of the
# second.
NO_SECOND_READING = {"add-required-with-default": "format 2 has no default values"}
DIFFERS = {"string-to-binary": {"rows"}}


def changed(name: str, strategy: str, options: Options, kind: str, root: Path) -> list[dict]:
    attempt = ATTEMPTS[name]
    stage = _stage(name, "", kind, root)
    table = stage.catalog.load_table(IDENTIFIER)
    if attempt.column:
        with table.update_schema() as change:
            change.add_column("extra", attempt.column)
    old = [
        row | ({NEW: attempt.value} if attempt.column else {}) for row in some_orders(options, 1)
    ]
    if attempt.prepare:
        attempt.prepare(table)
    _add(table, old)
    if attempt.between:
        attempt.between(table)
    table.refresh()
    before, steps = table.metadata_location, {}
    facts = {"schema": table.schema().schema_id, "spec": table.spec().spec_id}
    outcome = _try(attempt, name, table, old, options, steps)
    end = stage.catalog.load_table(IDENTIFIER)
    if outcome == "refused":
        stage.check("refused, and something has changed", end.metadata_location == before)
    stage.unreadable, stage.differs = NO_SECOND_READING.get(name), DIFFERS.get(name, set())
    return [
        verdict(
            stage,
            CHANGED[name],
            "CHANGED",
            name,
            strategy,
            outcome=outcome,
            steps=steps,
            reasons=[step for step in steps.values() if step != "ok"],
            ids={"before": facts, "after": _ids(end)},
        )
        | {"evidence": stage}
    ]


def _remove_first(table: Table) -> None:
    table.delete(
        EqualTo(table.schema().find_column_name(ORDER), some_orders(Options(), 1)[0][ORDER])
    )
    table.refresh()


def _ids(table: Table) -> dict:
    return {"schema": table.schema().schema_id, "spec": table.spec().spec_id}


def _try(attempt: Attempt, name, table: Table, old: Rows, options: Options, steps: dict) -> str:
    """Change, look at the old rows, add new ones, and look at all of them."""

    def step(what: str, action: Callable[[], object]) -> object:
        try:
            found = action()
        except Exception as error:
            steps[what] = f"{type(error).__name__}: {str(error).splitlines()[0][:160]}"
            return None
        steps[what] = "ok"
        return True if found is None else found

    if step("change", lambda: attempt.act(table)) is None:
        return "refused"
    table.refresh()
    columns = {field.field_id for field in table.schema().fields}
    there = [
        {n: attempt.as_it_was(row[n]) if n == NEW and n in row else row.get(n) for n in columns}
        for row in old
    ]
    if name == "add-required-with-default":
        there = [row | {NEW: "shop"} for row in there]
    if (seen := step("read", lambda: _scan(table))) is not None and not same(seen, there):
        return "wrong"
    last = max(columns)
    new = [
        row | ({last: attempt.value_afterwards} if attempt.value_afterwards is not None else {})
        for row in some_orders(options, 2)
    ]
    new = [{number: row.get(number) for number in columns} for row in new]
    wrote = step("write", lambda: _add(table, new))
    if seen is None or wrote is None:
        return "broken"
    everything = step("read all", lambda: _scan(table))
    if everything is None:
        return "broken"
    if not same(everything, there + new):
        return "wrong"
    # Copy-on-write: a file is read, written again without the row, and taken out of its partition.
    if step("remove one", lambda: _remove_first(table)) is None:
        return "broken"
    if not same(_scan(table), there[1:] + new):
        return "wrong"
    return "beyond" if name in BEYOND else "accepted"


# --- later ----------------------------------------------------------------------------------------


def later(name: str, strategy: str, options: Options, kind: str, root: Path) -> list[dict]:
    stage = _stage(f"{name}--{strategy}", strategy, kind, root, declared(strategy))
    table = lambda: stage.catalog.load_table(IDENTIFIER)  # noqa: E731
    operations = one_after_the_other(options.seed, options.orders)
    code = stage.finish(stage.start("writer", operations[:GOOD]))
    stage.check("the writer failed", code == 0)
    target = table().metadata.current_snapshot_id
    first = table().schema().column_names
    one_after_another(rename_amount, add_channel, partition_by("order_date"))(table())
    code = stage.finish(stage.start("writer", operations))
    stage.check("an application for the first schema failed", code == 0)
    done = stage.look("done")
    stage.check("done, but wrong", done["state"] == digest(expected_state(operations)))
    evolved = table()
    then = evolved.scan(snapshot_id=target).to_arrow()
    facts = {"an old snapshot has the columns of its time": then.column_names == first}

    wanted = expected_state(operations)
    match name:
        case "went-back":
            recovery.rollback(table(), target, dict.fromkeys(TAKEN_BACK, AGAIN))
            wanted = expected_state(operations[:GOOD])
        case "expired":
            recovery.expiry(table(), recovery.all_but_current(table()))
        case "cleaned":
            left_behind = _leave_something(stage)
            recovery.expiry(table(), recovery.all_but_current(table()))
            make_disposable(catalogs.warehouse(stage.directory), stage.name)
            Registry(stage.catalog).create()
            config = {"strategy": "fenced", "window": WINDOW, "expire": False}
            code = stage.finish(stage.launch("maintenance", "cleaner", config))
            stage.check("the maintenance failed", code == 0)
            still = {path.name for path in _data_files(stage)} & left_behind
            stage.check(f"still there: {still}", not still)
    left = stage.look(name)
    stage.check("the rows are not what they should be", left["state"] == digest(wanted))
    now = table()
    facts["the current rows have the columns of today"] = (
        now.scan().to_arrow().column_names == evolved.schema().column_names
    )
    facts["no schema and no partition spec is gone"] = (
        now.metadata.schemas == evolved.metadata.schemas
        and now.metadata.partition_specs == evolved.metadata.partition_specs
        and _ids(now) == _ids(evolved)
    )
    for fact, true in facts.items():
        stage.check(f"not true: {fact}", true)
    code = stage.finish(stage.start("again", operations))
    final = stage.inspect()
    state = final.state(final.current)
    right = code == 0 and digest(state) == digest(expected_state(operations))
    return [
        verdict(
            stage,
            LATER[name],
            "LATER",
            name,
            strategy,
            outcome="right" if right else "wrong",
            facts=facts,
            looks=stage.looks,
            shape=shape(table()),
            snapshots=final.snapshots(),
        )
        | {"evidence": stage}
    ]


def _leave_something(stage: Stage) -> set[str]:
    """A writer is killed when its files are there, and nobody will ever refer to them."""
    before = _data_files(stage)
    order = Operation("op-0009", (Action("place", "ord-90001", 4_200, "2026-01-06", True),))
    strike = {"operation": order.id, "point": METADATA, "how": "kill"}
    code = stage.finish(stage.start("killed", [order], strike))
    left = {path.name for path in _data_files(stage) - before}
    stage.check("the writer was not killed, or has left nothing", code < 0 and bool(left))
    return left


def _data_files(stage: Stage) -> set[Path]:
    return set(Path(catalogs.warehouse(stage.directory).removeprefix("file://")).rglob("*.parquet"))
