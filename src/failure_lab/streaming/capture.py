"""Runs the workload on PostgreSQL and lets Debezium capture it into topics of its own.

A capture ends when it can be proved complete, not when it was quiet for a while:

1. After its last transaction the application writes to a table that nobody else uses, the fence.
2. The record of the fence arrives in Kafka.
3. The connector is stopped. It then saves its position in the source, which Kafka Connect only does
   for records that Kafka has confirmed. That position must have reached the fence.

From then on nobody writes to the topics, so their end offsets are the end of the log. As a second
proof, each change of the workload must be in the log at least once. Consumers of one capture read
exactly the same records at the same offsets.
"""

import json
import secrets
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import NewTopic
from psycopg import sql

from failure_lab.streaming import services
from failure_lab.streaming.consumer import as_rows
from failure_lab.streaming.records import Partition, Record, decode
from failure_lab.streaming.reference import RELATIONS, expected_state
from failure_lab.streaming.services import ServicesError, connect_api, wait_until
from failure_lab.streaming.workload import KEYS, Change, Transaction, plan_transactions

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
-- Without this, an update or a delete does not say what the row was before.
alter table orders replica identity full;
alter table order_items replica identity full;
"""


@dataclass(frozen=True)
class Capture:
    name: str  # of the database, the connector, the slot, and the prefix of topics and groups
    directory: Path
    changes: list[Change]  # in the order in which they were committed
    records: list[Record]
    target: dict[Partition, int]
    facts: dict

    @property
    def target_file(self) -> Path:
        return self.directory / "target.json"


def topics(name: str) -> dict[str, str]:
    return {table: f"{name}.public.{table}" for table in KEYS}


def places(name: str) -> list[Partition]:
    return [(topic, p) for topic in topics(name).values() for p in range(PARTITIONS)]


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
    planned = plan_transactions(seed, orders)
    try:
        _prepare(name)
        when_ready(name, directory)
        with services.database(name) as main, services.database(name) as other:
            if kind == "reemitted":
                first, second = _cut(planned, 1 / 3), _cut(planned, 2 / 3)
                changes = _execute(planned[:first], main, other)
                _save_position(name)
                changes += _execute(planned[first:second], main, other)
                _kill_connect_after(name, changes)
                changes += _execute(planned[second:], main, other)
            else:
                changes = _execute(planned, main, other)
            fence = _fence(name, main)
            end = _finish(name, fence)
            source = _source_state(main)
        target = {place: end[place] for place in places(name)}
        records = read_log(target)
        _require_complete(changes, records, source)
        facts = {
            "name": name,
            "kind": kind,
            "seed": seed,
            "orders": orders,
            "captured_at": stamp,
            "transactions": len(planned),
            "changes": len(changes),
            "records": len(records),
            "fence": fence,
            "target": as_rows(target),
            "versions": _versions(records),
        }
        _write_evidence(directory, facts, changes, records)
    except BaseException:
        release(name)
        raise
    return Capture(name, directory, changes, records, target, facts)


def _prepare(name: str) -> None:
    with services.database() as db:
        db.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
    with services.database(name) as db:
        db.execute(SOURCE_SCHEMA)
    admin = services.kafka_admin()  # it takes its answers with it when it is collected
    created = admin.create_topics(
        [NewTopic(topic, PARTITIONS, 1) for topic in topics(name).values()]
        + [NewTopic(f"{name}.public.capture_fence", 1, 1)]
    )
    for future in created.values():
        future.result(30)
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
            "publication.autocreate.mode": "filtered",
            "table.include.list": "public.orders,public.order_items,public.capture_fence",
            # The tables are empty. How a snapshot and the changes after it fit together is F11.
            "snapshot.mode": "no_data",
            "key.converter": json_converter,
            "key.converter.schemas.enable": "false",
            "value.converter": json_converter,
            "value.converter.schemas.enable": "false",
        },
    )
    _wait_for_capture(name)


def _wait_for_capture(name: str) -> None:
    """Changes are captured from the moment at which the slot exists. Active means being read."""
    query = "select 1 from pg_replication_slots where slot_name = %s and active"
    with services.database() as db:
        wait_until("Debezium reads the log", lambda: db.execute(query, [name]).fetchone())


def _cut(planned: list[Transaction], share: float) -> int:
    n = round(len(planned) * share)
    return n - 1 if planned[n - 1].commits_after_next else n


def _execute(
    planned: list[Transaction], main: psycopg.Connection, other: psycopg.Connection
) -> list[Change]:
    """Returns the changes in the order in which they were committed."""
    committed: list[Change] = []
    n = 0
    while n < len(planned):
        if planned[n].commits_after_next and n + 1 < len(planned):
            with other.transaction():
                _write(planned[n], other)
                with main.transaction():
                    _write(planned[n + 1], main)
            committed += [*planned[n + 1].changes, *planned[n].changes]
            n += 2
        else:
            with main.transaction():
                _write(planned[n], main)
            committed += planned[n].changes
            n += 1
    return committed


def _write(transaction: Transaction, db: psycopg.Connection) -> None:
    bulk = [c for c in transaction.changes if transaction.kind == "place" and c.table != "orders"]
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


def _kill_connect_after(name: str, changes: list[Change]) -> None:
    """Kill Kafka Connect when Kafka has everything so far, but the position is not saved."""
    expected = len(changes) + sum(change.op == "d" for change in changes)  # and its tombstone
    wait_until(
        "all changes are in Kafka", lambda: sum(end_offsets(places(name)).values()) >= expected
    )
    services.kill_connect()
    services.start_connect()
    _wait_for_capture(name)


def _fence(name: str, db: psycopg.Connection) -> dict:
    db.execute("insert into capture_fence values (1)")
    place = (f"{name}.public.capture_fence", 0)
    wait_until("the fence is in Kafka", lambda: end_offsets([place])[place])
    record = read_log(end_offsets([place]))[0]
    return {"lsn": record.lsn, "txId": record.value["source"]["txId"]}


def _finish(name: str, fence: dict) -> dict[Partition, int]:
    saved = _stop(name)
    if saved < fence["lsn"]:
        raise ServicesError(f"the capture stopped at {saved}, before the fence at {fence['lsn']}")
    fence["saved_position"] = saved
    return end_offsets(places(name))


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


def change_identity(record: Record) -> tuple | None:
    """The identity given by the application, for the laboratory only. A tombstone has none."""
    if record.value is None:
        return None
    row = record.value["after"] or record.value["before"]
    key = (row[column] for column in KEYS[record.table])
    return (record.table, *key, record.value["op"] == "d", row["version"])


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


def _require_complete(changes: list[Change], records: list[Record], source: dict) -> None:
    planned = {change.identity for change in changes}
    captured = {change_identity(record) for record in records} - {None}
    if planned != captured:
        raise ServicesError(
            f"the log is not what was written: {len(planned - captured)} changes missing, "
            f"{len(captured - planned)} unknown"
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
    directory: Path, facts: dict, changes: list[Change], records: list[Record]
) -> None:
    (directory / "capture.json").write_text(json.dumps(facts, indent=2) + "\n")
    for name, lines in (
        ("workload.jsonl", [vars(change) for change in changes]),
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
        query = "select active from pg_replication_slots where slot_name = %s"
        wait_until(
            "the slot is free",
            lambda: (db.execute(query, [name]).fetchone() or (False,))[0] is False,
        )
        db.execute(
            "select pg_drop_replication_slot(slot_name) from pg_replication_slots"
            " where slot_name = %s",
            [name],
        )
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
