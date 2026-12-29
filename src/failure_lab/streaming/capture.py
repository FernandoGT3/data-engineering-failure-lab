"""Runs the workload on PostgreSQL and lets Debezium capture it into topics of its own.

A capture ends when it can be proved complete, not when it was quiet for a while:

1. After its last transaction the application writes to a table that nobody else uses, the fence.
2. The record of the fence arrives in Kafka.
3. The connector is stopped. It then saves its position in the source, which Kafka Connect only does
   for records that Kafka has confirmed. That position must have reached the fence.

From then on nobody writes to the topics, so their end offsets are the end of the log. As a second
proof, each change of the workload must be in the log at least once. Consumers of one capture read
exactly the same records at the same offsets.

A snapshot is the exception to the second proof: changes from before it are in the log only as rows,
or not at all. Then each change that was committed after the last snapshot must be there.
"""

import json
import secrets
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import NewTopic
from psycopg import sql

from failure_lab.provenance import provenance
from failure_lab.streaming import services
from failure_lab.streaming.consumer import as_rows
from failure_lab.streaming.identities import fault_missing, repetitions
from failure_lab.streaming.reconciliation import signatures
from failure_lab.streaming.records import (
    CONTROL_TOPICS,
    Partition,
    Record,
    change_identity,
    decode,
)
from failure_lab.streaming.reference import expected_state
from failure_lab.streaming.services import ServicesError, connect_api, wait_until
from failure_lab.streaming.tables import KEYS, RELATIONS
from failure_lab.streaming.workload import (
    Change,
    Transaction,
    plan_lifecycle,
    plan_snapshot,
    plan_transactions,
)

PARTITIONS = 3
SOURCE_SCHEMA = """
create table orders (
    order_id text primary key, status text not null, amount_cents bigint not null,
    order_date date not null, version integer not null
);
create table order_items (
    order_id text, line integer, sku text not null, quantity integer not null,
    unit_price_cents bigint not null, version integer not null, primary key (order_id, line)
);
create table capture_fence (id integer primary key);
insert into capture_fence values (0);
-- Without this, an update or a delete does not say what the row was before.
alter table orders replica identity full;
alter table order_items replica identity full;
"""
# A snapshot reads the tables in this order. The query for the fence waits for a lock, so the lab
# can hold a real snapshot between the orders and their items. An advisory lock needs no
# transaction id. A lock on a table does, and then the snapshot would not even begin.
TABLES = ("orders", "capture_fence", "order_items")
GATE = 7
GATED = f"select f.* from capture_fence f where pg_advisory_lock_shared({GATE})::text = ''"


@dataclass(frozen=True)
class Capture:
    name: str  # of the database, the connector, the slot, and the prefix of topics and groups
    directory: Path
    transactions: list[Transaction]  # in the order in which they were committed
    records: list[Record]
    begin: dict[Partition, int]  # the first offsets that Kafka still has
    target: dict[Partition, int]
    facts: dict

    @property
    def changes(self) -> list[Change]:
        return _changes(self.transactions)


def _changes(transactions: list[Transaction]) -> list[Change]:
    return [change for transaction in transactions for change in transaction.changes]


def topics(name: str) -> dict[str, str]:
    return {table: f"{name}.public.{table}" for table in KEYS}


def places(name: str) -> list[Partition]:
    return [(topic, p) for topic in topics(name).values() for p in range(PARTITIONS)]


def control_places(name: str) -> list[Partition]:
    """Where Debezium says when transactions begin and end, and how a snapshot went."""
    return [(f"{name}.{topic}", 0) for topic in CONTROL_TOPICS]


def capture(
    kind: str,
    seed: int,
    orders: int,
    root: Path,
    when_ready: Callable[[str, Path], None] = lambda name, directory: None,
) -> Capture:
    """``when_ready`` is called when the topics exist and nothing was written yet."""
    name = f"lab_{secrets.token_hex(4)}"
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    directory = root / f"{stamp}-{kind}-{name.removeprefix('lab_')}"
    directory.mkdir(parents=True)
    try:
        with _source(name) as main, services.database(name) as other:
            source = _Source(name, main, other, directory)
            if kind.startswith("snapshot"):
                required = _capture_snapshot(source, kind, seed, orders, when_ready, directory)
            else:
                plan = plan_lifecycle if kind.startswith("lifecycle") else plan_transactions
                _connect(name, "no_data")
                _wait_for_capture(name)
                when_ready(name, directory)
                _capture_changes(source, plan(seed, orders), kind.endswith("reemitted"))
                required = source.changes
            fence = _fence(name, main)
            end = _finish(name, fence)
            source.sign("end")
            rows = _source_state(main)
        target = {place: end[place] for place in [*places(name), *control_places(name)]}
        log = read_log(target)
        records = [r for r in log if r.table in KEYS]
        changes = source.changes
        _require_complete(changes, required, records, rows)
        repeated = repetitions(records)
        if missing := fault_missing(kind, repeated):
            # Not a refuted hypothesis. Nothing was tested.
            raise ServicesError(f"the fault did not take place: {missing}")
        facts = {
            "name": name,
            "kind": kind,
            "seed": seed,
            "orders": orders,
            "captured_at": stamp,
            "code": provenance(),
            "transactions": len(source.committed),
            "changes": len(changes),
            "records": len(records),
            "control_records": len(log) - len(records),
            "fence": fence,
            "repeated": repeated,
            "target": as_rows(target),
            "versions": _versions(records),
        }
        _write_evidence(directory, facts, source.committed, log)
    except BaseException:
        release(name)
        raise
    begin = dict.fromkeys(target, 0)
    return Capture(name, directory, source.committed, records, begin, target, facts)


@dataclass
class _Source:
    """The database of the store, and what was committed to it so far."""

    name: str
    main: psycopg.Connection
    other: psycopg.Connection
    directory: Path
    committed: list[Transaction] = field(default_factory=list)

    @property
    def changes(self) -> list[Change]:
        return _changes(self.committed)

    def run(self, planned: list[Transaction]) -> None:
        self.committed += _execute(planned, self.main, self.other)

    def sign(self, label: str) -> None:
        """Note what the source contains now, before anything else is written to it."""
        point = source_point(self.name, label)
        unfinished = self.directory / f"{label}.unfinished"
        unfinished.write_text(json.dumps(point | {"transactions": len(self.committed)}) + "\n")
        unfinished.rename(self.directory / f"point-{label}.json")


def _capture_changes(source: _Source, planned: list[Transaction], reemitted: bool) -> None:
    first, second = _window(planned)
    source.run(planned[:first])
    if reemitted:
        _wait_for_records(source.name, source.changes)
        _save_position(source.name)
    source.run(planned[first:second])
    source.sign("middle")
    if reemitted:
        # Kafka has everything so far, but the position is not saved.
        _wait_for_records(source.name, source.changes)
        services.kill_connect()
        services.start_connect()
        _wait_for_capture(source.name)
    source.run(planned[second:])


def _capture_snapshot(
    source: _Source,
    kind: str,
    seed: int,
    orders: int,
    when_ready: Callable[[str, Path], None],
    directory: Path,
) -> list[Change]:
    """Returns the changes that the log has to contain, those from after the last snapshot."""
    name, plan = source.name, plan_snapshot(seed, orders)
    source.run(plan.before)
    held = kind != "snapshot-repeated"
    with services.database(name) as gate:
        if held:
            gate.execute("select pg_advisory_lock(%s)", [GATE])
        _connect(name, "initial")
        when_ready(name, directory)
        if held:
            # In this database: another capture may be waiting for its turn, also with such a lock.
            waiting = """select 1 from pg_locks where locktype = 'advisory' and not granted
                and database = (select oid from pg_database where datname = current_database())"""
            wait_until("the snapshot waits", lambda: gate.execute(waiting).fetchone())
            source.run(plan.during)
            if kind == "snapshot":
                gate.execute("select pg_advisory_unlock(%s)", [GATE])
        if kind == "snapshot":
            _wait_for_snapshots(name, 1)
            source.run([*plan.down, plan.open, *plan.after])
            return _changes(source.committed[len(plan.before) :])
        orders_topic = [place for place in places(name) if place[0].endswith(".orders")]
        if held:  # Debezium keeps back the last row that it read
            wait_until(
                "orders of the snapshot are in Kafka",
                lambda: sum(end_offsets(orders_topic).values()) >= len(plan.before) // 3,
            )
        else:
            _wait_for_snapshots(name, 1)
            begun = sum(end_offsets(places(name)).values())
            source.run(plan.during)
            wait_until(
                "changes after the snapshot are in Kafka",
                lambda: (
                    sum(end_offsets(places(name)).values())
                    >= begun + _records_of(_changes(plan.during))
                ),
            )
        services.kill_connect()
        source.run(plan.down)
        with source.other.transaction():  # it is open while the second snapshot is taken
            _write(plan.open, source.other)
            if held:
                gate.execute("select pg_advisory_unlock(%s)", [GATE])
            services.start_connect()
            _wait_for_snapshots(name, 1 if held else 2)
    source.committed.append(plan.open)
    source.run(plan.after)
    return _changes([plan.open, *plan.after])


def _wait_for_snapshots(name: str, number: int) -> None:
    place = (f"{name}.notifications", 0)

    def completed() -> bool:
        notices = read_log(end_offsets([place]))
        return sum(r.value["type"] == "COMPLETED" for r in notices) >= number

    wait_until(f"snapshot {number} is complete", completed)


@contextmanager
def _source(name: str) -> Iterator[psycopg.Connection]:
    _prepare(name)
    with services.database(name) as db:
        yield db


def _prepare(name: str) -> None:
    with services.database() as db:
        db.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
    with services.database(name) as db:
        db.execute(SOURCE_SCHEMA)
        # Made here, because Debezium would wait for the snapshot's gate to do it.
        db.execute(
            sql.SQL("create publication {} for table {}").format(
                sql.Identifier(name), sql.SQL(", ").join(map(sql.Identifier, TABLES))
            )
        )
    admin = services.kafka_admin()  # it takes its answers with it when it is collected
    created = admin.create_topics(
        [NewTopic(topic, PARTITIONS, 1) for topic in topics(name).values()]
        + [NewTopic(f"{name}.public.capture_fence", 1, 1)]
        + [NewTopic(topic, 1, 1) for topic, _ in control_places(name)]
    )
    for future in created.values():
        future.result(30)


def _connect(name: str, snapshot: str) -> None:
    json_converter = "org.apache.kafka.connect.json.JsonConverter"
    connect_api(
        "PUT",
        f"/connectors/{name}/config",
        {
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "tasks.max": "1",
            "plugin.name": "pgoutput",
            "database.hostname": "postgres",
            "database.user": "lab",
            "database.password": "${env:LAB_DATABASE_PASSWORD}",
            "database.dbname": name,
            "topic.prefix": name,
            "slot.name": name,
            "publication.name": name,
            "publication.autocreate.mode": "disabled",
            "table.include.list": ",".join(f"public.{table}" for table in TABLES),
            "snapshot.mode": snapshot,
            "snapshot.select.statement.overrides": "public.capture_fence",
            "snapshot.select.statement.overrides.public.capture_fence": GATED,
            "provide.transaction.metadata": "true",
            "notification.enabled.channels": "sink",
            "notification.sink.topic.name": f"{name}.notifications",
            "key.converter": json_converter,
            "key.converter.schemas.enable": "false",
            "value.converter": json_converter,
            "value.converter.schemas.enable": "false",
        },
    )


def _wait_for_capture(name: str) -> None:
    """Changes are captured from the moment at which the slot exists. Active means being read."""
    query = "select 1 from pg_replication_slots where slot_name = %s and active"
    with services.database() as db:
        wait_until("Debezium reads the log", lambda: db.execute(query, [name]).fetchone())


def _window(planned: list[Transaction]) -> tuple[int, int]:
    """Which transactions Debezium sends twice: a third of them, or those about deleted rows."""
    n = len(planned)
    about = [i for i, t in enumerate(planned) if t.kind in ("replace", "rekey", "restore")]
    first, second = (about[0] - 1, about[-1] + 1) if about else (round(n / 3), round(n * 2 / 3))
    # Two transactions that overlap stay together.
    return tuple(cut - planned[cut - 1].commits_after_next for cut in (first, second))


def _execute(
    planned: list[Transaction], main: psycopg.Connection, other: psycopg.Connection
) -> list[Transaction]:
    """Returns the transactions in the order in which they were committed."""
    committed: list[Transaction] = []
    n = 0
    while n < len(planned):
        if planned[n].commits_after_next and n + 1 < len(planned):
            with other.transaction():
                _write(planned[n], other)
                with main.transaction():
                    _write(planned[n + 1], main)
            committed += [planned[n + 1], planned[n]]
            n += 2
        else:
            with main.transaction():
                _write(planned[n], main)
            committed.append(planned[n])
            n += 1
    return committed


def _write(transaction: Transaction, db: psycopg.Connection) -> None:
    if transaction.changes_keys:
        _change_keys(transaction, db)
        return
    copied = transaction.kind in ("place", "restore")
    bulk = [c for c in transaction.changes if copied and c.table != "orders"]
    for change in transaction.changes:
        if change in bulk:
            continue
        table, key = sql.Identifier(change.table), KEYS[change.table]
        where = sql.SQL(" and ").join(sql.SQL("{} = %s").format(sql.Identifier(c)) for c in key)
        if change.op == "c":
            marks = sql.SQL(", ").join(sql.Placeholder() for _ in change.after)
            done = db.execute(
                sql.SQL("insert into {} values ({})").format(table, marks), [*change.after.values()]
            )
        elif change.op == "u":
            values = {c: v for c, v in change.after.items() if c not in key}
            assign = sql.SQL(", ").join(
                sql.SQL("{} = %s").format(sql.Identifier(c)) for c in values
            )
            done = db.execute(
                sql.SQL("update {} set {} where {}").format(table, assign, where),
                [*values.values(), *change.key],
            )
        else:
            done = db.execute(sql.SQL("delete from {} where {}").format(table, where), change.key)
        if done.rowcount != 1:
            raise RuntimeError(f"{change.op} on {change.table} {change.key}: {done.rowcount} rows")
    if bulk:  # as an application that writes several rows at once would do
        with db.cursor() as cursor, cursor.copy("copy order_items from stdin") as copy:
            for change in bulk:
                copy.write_row([*change.after.values()])


def _change_keys(transaction: Transaction, db: psycopg.Connection) -> None:
    for old, new in zip(transaction.changes[::2], transaction.changes[1::2], strict=True):
        key = KEYS[old.table]
        done = db.execute(
            sql.SQL("update {} set {} where {}").format(
                sql.Identifier(old.table),
                sql.SQL(", ").join(sql.SQL("{} = %s").format(sql.Identifier(c)) for c in new.after),
                sql.SQL(" and ").join(sql.SQL("{} = %s").format(sql.Identifier(c)) for c in key),
            ),
            [*new.after.values(), *old.key],
        )
        if done.rowcount != 1:
            raise RuntimeError(f"key of {old.table} {old.key}: {done.rowcount} rows")


def _save_position(name: str) -> None:
    _stop(name)
    connect_api("PUT", f"/connectors/{name}/resume")
    _wait_for_capture(name)


def _stop(name: str) -> int:
    """Stop the connector in an orderly way, and return the position that it saved."""
    connect_api("PUT", f"/connectors/{name}/stop")

    def stopped() -> bool:
        state = connect_api("GET", f"/connectors/{name}/status")
        return state["connector"]["state"] == "STOPPED" and not state["tasks"]

    wait_until("the connector is stopped", stopped)
    saved = wait_until(
        "the connector has a saved position",
        lambda: connect_api("GET", f"/connectors/{name}/offsets")["offsets"],
    )
    return saved[0]["offset"]["lsn"]


def _wait_for_records(name: str, changes: list[Change]) -> None:
    expected = _records_of(changes)
    wait_until(
        "all changes are in Kafka", lambda: sum(end_offsets(places(name)).values()) >= expected
    )


def _records_of(changes: list[Change]) -> int:
    return len(changes) + sum(change.op == "d" for change in changes)  # which have a tombstone


def _fence(name: str, db: psycopg.Connection) -> dict:
    db.execute("insert into capture_fence values (1)")
    place = (f"{name}.public.capture_fence", 0)

    def arrived() -> list[Record]:  # a snapshot also sends the row that was there from the start
        return [r for r in read_log(end_offsets([place])) if r.value["after"]["id"] == 1]

    record = wait_until("the fence is in Kafka", arrived)[0]
    return {"lsn": record.lsn, "txId": record.value["source"]["txId"]}


def _finish(name: str, fence: dict) -> dict[Partition, int]:
    saved = _stop(name)
    if saved < fence["lsn"]:
        raise ServicesError(f"the capture stopped at {saved}, before the fence at {fence['lsn']}")
    fence["saved_position"] = saved
    return end_offsets([*places(name), *control_places(name)])


def expire(place: Partition, offset: int) -> None:
    """Delete the records before ``offset``, as Kafka does when their retention ends."""
    admin = services.kafka_admin()
    for future in admin.delete_records([TopicPartition(*place, offset)]).values():
        future.result(30)


def _reader() -> Consumer:
    """For looking at the log. It belongs to no group of an experiment and confirms nothing."""
    return Consumer(
        {
            "bootstrap.servers": services.BOOTSTRAP,
            "group.id": "failure-lab-observer",
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
        }
    )


def end_offsets(wanted: list[Partition]) -> dict[Partition, int]:
    consumer = _reader()
    try:
        return {
            place: consumer.get_watermark_offsets(TopicPartition(*place), timeout=20)[1]
            for place in wanted
        }
    finally:
        consumer.close()


def read_log(end: dict[Partition, int]) -> list[Record]:
    """Every record before ``end``, by partition and offset."""
    consumer = _reader()
    consumer.assign([TopicPartition(*place, 0) for place in end])
    records: list[Record] = []
    total = sum(end.values())

    def complete() -> bool:
        while (message := consumer.poll(0.5)) is not None:
            if message.error():
                raise ServicesError(str(message.error()))
            records.append(decode(message))
        return len(records) >= total

    try:
        if total:
            wait_until("the whole log is read", complete)
    finally:
        consumer.close()
    return sorted(records, key=lambda r: (r.topic, r.partition, r.offset))


def _source_state(db: psycopg.Connection) -> dict:
    return {
        table: db.execute(
            sql.SQL("select {} from {}").format(
                sql.SQL(", ").join(map(sql.Identifier, RELATIONS[table].columns)),
                sql.Identifier(table),
            )
        ).fetchall()
        for table in KEYS
    }


def _require_complete(
    changes: list[Change], required: list[Change], records: list[Record], source: dict
) -> None:
    captured = {change_identity(r) for r in records if r.value and r.value["op"] != "r"}
    missing = {change.identity for change in required} - captured
    unknown = captured - {change.identity for change in changes}
    if missing or unknown:
        raise ServicesError(
            f"the log is not what was written: {len(missing)} changes missing, "
            f"{len(unknown)} unknown"
        )
    truth = expected_state(changes)
    for table, rows in source.items():
        if sorted(rows) != sorted(truth[table]):
            raise ServicesError(f"the reference and PostgreSQL disagree about {table}")


def _versions(records: list[Record]) -> dict:
    with services.database() as db:
        postgres = db.execute("show server_version").fetchone()[0]
    return {
        "postgres": postgres,
        "kafka_connect": connect_api("GET", "/")["version"],
        "debezium": records[0].value["source"]["version"],
        "images": services.compose("config", "--images", capture=True).split(),
    }


def _write_evidence(
    directory: Path,
    facts: dict,
    committed: list[Transaction],
    records: list[Record],
) -> None:
    (directory / "capture.json").write_text(json.dumps(facts, indent=2) + "\n")
    for name, lines in (
        (
            "workload.jsonl",
            [
                {"transaction": n, "kind": transaction.kind, **vars(change)}
                for n, transaction in enumerate(committed, 1)
                for change in transaction.changes
            ],
        ),
        ("log.jsonl", [vars(record) for record in records]),
    ):
        text = "".join(json.dumps(line, default=str) + "\n" for line in lines)
        (directory / name).write_text(text)
    # Last, and at once: running consumers take its existence as the end of the log.
    unfinished = directory / "target.json.unfinished"
    unfinished.write_text(json.dumps(facts["target"]) + "\n")
    unfinished.rename(directory / "target.json")


def release(name: str) -> None:
    """Remove what one capture created in the services. An abandoned slot would keep the WAL."""
    if not name.startswith("lab_"):
        raise ValueError(f"not a capture: {name}")
    if name in connect_api("GET", "/connectors"):
        connect_api("DELETE", f"/connectors/{name}")
    with services.database() as db:
        in_use = "select 1 from pg_replication_slots where slot_name = %s and active"
        wait_until("the slot is free", lambda: not db.execute(in_use, [name]).fetchone())
        # The slot goes with the database.
        db.execute(sql.SQL("drop database if exists {} with (force)").format(sql.Identifier(name)))
    admin = services.kafka_admin()
    own = [topic for topic in admin.list_topics(timeout=20).topics if topic.startswith(f"{name}.")]
    groups = [g.group_id for g in admin.list_consumer_groups().result(20).valid]
    for futures in (
        admin.delete_topics(own) if own else {},
        admin.delete_consumer_groups(mine)
        if (mine := [g for g in groups if g.startswith(f"{name}.")])
        else {},
    ):
        for future in futures.values():
            future.result(30)


def source_point(name: str, label: str) -> dict:
    """A position in the log of PostgreSQL, and what the tables contained exactly there."""
    slot = f"{name}_{label}"
    with (
        services.database(name, replication=True) as replication,
        services.database(name) as db,
    ):
        # The snapshot is valid while this connection does nothing else.
        created = replication.pgconn.exec_(
            f"CREATE_REPLICATION_SLOT {slot} TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT".encode()
        )
        if created.ntuples != 1:
            raise services.ServicesError(created.error_message.decode())
        position, snapshot = (created.get_value(0, column).decode() for column in (1, 2))
        with db.transaction():
            db.execute("set transaction isolation level repeatable read, read only")
            db.execute(f"set transaction snapshot '{snapshot}'")
            lsn = db.execute("select %s::pg_lsn - '0/0'::pg_lsn", [position]).fetchone()[0]
            found = signatures(lambda query: db.execute(query).fetchall(), "postgres")
    return {"label": label, "lsn": int(lsn), "signatures": found}
