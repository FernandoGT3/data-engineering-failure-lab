"""Compares the sink with PostgreSQL, using queries that somebody could really run on both.

A comparison means something only if both sides stand at the same point. In the source, a point is
a position of the log together with the state that belongs to it. PostgreSQL provides both at once
when it creates a replication slot: the slot begins exactly where the exported snapshot ends.

Nothing here knows the reference of the lab, and nothing here repairs the sink.
"""

import json
from collections.abc import Callable

from failure_lab.streaming import services

_TEXT = {
    "orders": "concat_ws('|', order_id, status, amount_cents, order_date, version)",
    "order_items": "concat_ws('|', order_id, line, sku, quantity, unit_price_cents, version)",
}
_KEY = {"orders": "order_id", "order_items": "concat_ws('|', order_id, line)"}
# The first 60 bits of the hash, as a number. Adding them up does not depend on the order of rows.
_NUMBER = {
    "postgres": "('x' || substr(md5({0}), 1, 15))::bit(60)::bigint",
    "duckdb": "('0x' || substr(md5({0}), 1, 15))::bigint",
}


def _each(query: str) -> str:
    return " union all ".join(
        query.format(table=table, key=_KEY[table], text=_TEXT[table]) for table in _TEXT
    )


def _queries(engine: str) -> dict[str, str]:
    number = _NUMBER[engine].replace("{0}", "{text}")
    in_sink = engine == "duckdb"
    return {
        "counts": _each("select '{table}', count(*)::text from {table}"),
        "totals": "select order_date::text, concat_ws('|', paid_orders, revenue_cents) "
        "from daily_revenue"
        if in_sink
        else "select order_date::text, concat_ws('|', count(*), sum(amount_cents)) "
        "from orders where status = 'paid' group by order_date",
        "checksum": _each(f"select '{{table}}', coalesce(sum({number}), 0)::text from {{table}}"),
        "keys": _each("select '{table} ' || {key}, '' from {table}"),
        "content": _each("select '{table} ' || {key}, md5({text}) from {table}"),
        # How many changes an order had. The source knows it only because the application counts.
        "versions": "select order_id, count(*)::text from order_changes "
        "join orders using (order_id) where op <> 'd' group by order_id"
        if in_sink
        else "select order_id, version::text from orders",
    }


METHODS = tuple(_queries("postgres"))


def signatures(run: Callable[[str], list[tuple]], engine: str) -> dict[str, dict[str, str]]:
    return {name: dict(run(query)) for name, query in _queries(engine).items()}


def differences(source: dict, sink: dict) -> dict[str, int]:
    """How many entries differ, by method. One is enough for an alarm."""
    return {
        name: sum(
            source[name].get(entry) != sink[name].get(entry)
            for entry in source[name].keys() | sink[name].keys()
        )
        for name in source
    }


def size(signature: dict[str, str]) -> int:
    """Bytes that a method moves from the source."""
    return len(json.dumps(signature))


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
