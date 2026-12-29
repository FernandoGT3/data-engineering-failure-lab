"""The analytical destination: one DuckDB file, written by one consumer.

The effects are the same for every strategy. The state of the source is kept by key, so writing it
twice does no harm. The history of changes and the revenue accumulate, as they do in most pipelines
that turn a changelog into totals, so writing them twice does.
"""

import json
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path

import duckdb

from failure_lab.database import connect
from failure_lab.streaming.reconciliation import signatures
from failure_lab.streaming.records import Partition, Record, to_date
from failure_lab.streaming.scenarios import Strategy
from failure_lab.streaming.tables import RELATIONS
from failure_lab.validation import State

_SCHEMA = """
create table if not exists orders (
    order_id text primary key, status text, amount_cents bigint, order_date date, version integer
);
create table if not exists order_items (
    order_id text, line integer, sku text, quantity integer, unit_price_cents bigint,
    version integer, primary key (order_id, line)
);
create table if not exists order_changes (
    order_id text, version integer, op text, status text, amount_cents bigint
);
create table if not exists daily_totals (
    order_date date primary key, paid_orders bigint, revenue_cents bigint
);
create or replace view daily_revenue as
    select * from daily_totals where paid_orders <> 0 or revenue_cents <> 0;

-- Progress. Only strategies that keep their position in the sink write to it.
create table if not exists positions (
    topic text, partition integer, next_offset bigint, primary key (topic, partition)
);
-- The last change of each entity, also of the deleted ones. Only with source identity.
create table if not exists entity_positions (
    topic text, entity text, lsn bigint, said text, primary key (topic, entity)
);
-- Records that claim to be the same change and say different things about it. None is discarded.
create table if not exists conflicts (identity text, known text, found text);
"""


def _follows_a_row(known: str, op: str) -> bool:
    """Whether a change stands at the very position of a snapshot that has the row before it.

    A snapshot has the position at which the log ended, so the next change may begin exactly there.
    They are not two versions of one change, and the change is the later one.
    """
    return json.loads(known)[0] == "r" and op != "r"


def _create(path: Path) -> None:
    """With small blocks. The default ones would make each of these tiny files 4 MB."""
    with duckdb.connect() as db:
        db.execute(f"attach '{path}' as sink (block_size 16384)")


class Sink:
    def __init__(self, path: Path, strategy: Strategy) -> None:
        if str(path) != ":memory:" and not path.exists():
            _create(path)
        self._db = connect(path)
        self._db.execute(_SCHEMA)
        self._strategy = strategy

    def positions(self) -> dict[Partition, int]:
        rows = self._db.execute("select topic, partition, next_offset from positions").fetchall()
        return {(topic, partition): offset for topic, partition, offset in rows}

    def begin(self) -> None:
        self._db.begin()

    def commit(self) -> None:
        self._db.commit()

    def write(self, records: Iterable[Record], wrote: Callable[[], None] = lambda: None) -> Counter:
        """Write the effects, and the progress that they represent, in the open transaction.

        ``wrote`` is called after each effect, for an experiment that wants to interrupt there.
        """
        outcomes: Counter = Counter()
        positions = self.positions()
        for record in records:
            outcome = self._write_one(record, positions)
            outcomes[outcome] += 1
            if outcome == "written":
                wrote()
        self._save_positions(positions)
        return outcomes

    def _save_positions(self, positions: dict[Partition, int]) -> None:
        for (topic, partition), next_offset in positions.items():
            self._db.execute(
                "insert or replace into positions values (?, ?, ?)", [topic, partition, next_offset]
            )

    def _write_one(self, record: Record, positions: dict[Partition, int]) -> str:
        if self._strategy.position_in_sink:
            if record.offset < positions.get(record.place, 0):
                return "known offset"
            positions[record.place] = record.offset + 1
        if record.value is None:
            if self._strategy.tombstone_deletes:
                self._delete(record)
            return "tombstone"
        if self._strategy.source_identity and not self._is_news(record):
            return "known change"
        self._apply(record)
        if self._strategy.position_in_row and record.value["after"] is None:
            self._db.execute(
                "delete from entity_positions where topic = ? and entity = ?",
                [record.topic, _entity(record)],
            )
        return "written"

    def _apply(self, record: Record, newest: bool = True) -> None:
        """The effects of a change. What accumulates does not mind the order, but the row does."""
        before, after = record.value["before"], record.value["after"]
        if record.table == "orders":
            self._order_changed(record.value["op"], before, after)
        columns = RELATIONS[record.table].columns
        if not newest:
            return
        if after is None:
            self._delete(record)
        else:
            marks = ", ".join("?" for _ in columns)
            self._db.execute(
                f"insert or replace into {record.table} values ({marks})",
                [to_date(after[c]) if c == "order_date" else after[c] for c in columns],
            )

    def _delete(self, record: Record) -> None:
        where = " and ".join(f"{column} = ?" for column in record.key)
        self._db.execute(f"delete from {record.table} where {where}", [*record.key.values()])

    def _is_news(self, record: Record) -> bool:
        """Whether the source made this change after the last one written for the same entity.

        A row is locked until the transaction that changed it ends, so for one entity the order of
        the log is the order of the changes. Between entities it is not: see docs/streaming.md.
        """
        entity = _entity(record)
        value = record.value
        said = json.dumps([value["op"], value["before"], value["after"]], sort_keys=True)
        known = self._db.execute(
            "select lsn, said from entity_positions where topic = ? and entity = ?",
            [record.topic, entity],
        ).fetchone()
        if known is not None and record.lsn == known[0] and _follows_a_row(known[1], value["op"]):
            known = None
        if known is not None and record.lsn <= known[0]:
            if record.lsn == known[0] and said != known[1]:
                self._conflict(f"{record.topic} {entity} {record.lsn}", known[1], said)
            return False
        self._db.execute(
            "insert or replace into entity_positions values (?, ?, ?, ?)",
            [record.topic, entity, record.lsn, said],
        )
        return True

    def _conflict(self, identity: str, known: object, found: object) -> None:
        self._db.execute(
            "insert into conflicts values (?, ?, ?)",
            [identity, json.dumps(known), json.dumps(found)],
        )

    def _conflicts(self) -> list[tuple]:
        return self._db.execute("select * from conflicts").fetchall()

    def unproven(self) -> dict[str, list]:
        """Why this sink cannot be trusted, as far as it knows itself."""
        return {"conflicts": found} if (found := self._conflicts()) else {}

    def held(self) -> dict[str, int]:
        return {}

    def _order_changed(self, op: str, before: dict | None, after: dict | None) -> None:
        row = after or before
        self._db.execute(
            "insert into order_changes values (?, ?, ?, ?, ?)",
            [row["order_id"], row["version"], op, row["status"], row["amount_cents"]],
        )
        for image, sign in ((before, -1), (after, 1)):
            if image is not None and image["status"] == "paid":
                self._db.execute(
                    """insert into daily_totals values (?, ?, ?) on conflict do update set
                       paid_orders = paid_orders + excluded.paid_orders,
                       revenue_cents = revenue_cents + excluded.revenue_cents""",
                    [to_date(image["order_date"]), sign, sign * image["amount_cents"]],
                )

    def state(self) -> State:
        return {
            name: self._db.execute(f"select {', '.join(r.columns)} from {name}").fetchall()
            for name, r in RELATIONS.items()
        }

    def failed_checks(self) -> dict[str, int]:
        """What monitoring would find here, without a laboratory and without the source."""
        found = {name: len(self._db.execute(query).fetchall()) for name, query in CHECKS.items()}
        return {name: count for name, count in found.items() if count}

    def signatures(self) -> dict:
        return signatures(lambda query: self._db.execute(query).fetchall(), "duckdb")

    def close(self) -> None:
        self._db.close()


def _entity(record: Record) -> str:
    return json.dumps(record.key, sort_keys=True)


# What monitoring could ask the sink, without a laboratory and without the source.
CHECKS: Mapping[str, str] = {
    "a change of an order is missing": """
        select order_id from order_changes where op <> 'd'
        group by order_id
        -- A row of a snapshot is where the history of an order begins.
        having max(version) - coalesce(min(version) filter (op = 'r'), 1) + 1
            <> count(distinct version)""",
    "a change of an order was written more than once": """
        select order_id from order_changes where op <> 'r'
        group by order_id, version, op having count(*) > 1""",
    "an order does not add up to its items": """
        select order_id from orders left join (
            select order_id, sum(quantity * unit_price_cents) as total
            from order_items group by order_id
        ) using (order_id) where amount_cents is distinct from total""",
    "revenue does not match the paid orders": """
        select order_date from daily_revenue full join (
            select order_date, sum(amount_cents) as total from orders where status = 'paid'
            group by order_date
        ) using (order_date) where revenue_cents is distinct from total""",
}
