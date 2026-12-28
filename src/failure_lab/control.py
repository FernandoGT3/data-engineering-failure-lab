"""Progress and publication state of the resilient strategy.

Everything here lives in the same database as the data, so that "these tables were published" and
"publication N exists" can be committed together.
"""

from collections.abc import Callable
from pathlib import Path

import duckdb

PUBLISHED_RELATIONS = ("order_events", "orders", "daily_revenue", "quarantined_events")


def create_control(database: Path) -> None:
    with duckdb.connect(str(database)) as connection:
        connection.execute("create schema if not exists control")
        connection.execute("create schema if not exists published")
        connection.execute(
            """
            create table if not exists control.deliveries (
                delivery_seq integer primary key,
                batch_id varchar not null,
                status varchar not null check (status in ('accepted', 'transformed'))
            )
            """
        )
        connection.execute(
            """
            create table if not exists control.publications (
                generation integer primary key,
                through_delivery_seq integer not null,
                published_at timestamptz not null
            )
            """
        )


def delivery_status(database: Path, delivery_seq: int) -> str | None:
    with duckdb.connect(str(database)) as connection:
        row = connection.execute(
            "select status from control.deliveries where delivery_seq = ?", [delivery_seq]
        ).fetchone()
    return row[0] if row else None


def record_status(database: Path, delivery_seq: int, batch_id: str, status: str) -> None:
    with duckdb.connect(str(database)) as connection:
        connection.execute(
            "insert or replace into control.deliveries values (?, ?, ?)",
            [delivery_seq, batch_id, status],
        )


def published_through(database: Path) -> int:
    """The last delivery included in what consumers see; 0 if nothing was ever published."""
    with duckdb.connect(str(database)) as connection:
        return connection.execute(
            "select coalesce(max(through_delivery_seq), 0) from control.publications"
        ).fetchone()[0]


def publish(database: Path, before_commit: Callable[[], None]) -> int:
    """Replace what consumers see with the working state, in one transaction."""
    with duckdb.connect(str(database)) as connection:
        connection.begin()
        for relation in PUBLISHED_RELATIONS:
            connection.execute(
                f"create or replace table published.{relation} as "
                f"select * from resilient.{relation}"
            )
        generation = connection.execute(
            """
            insert into control.publications
            select
                (select coalesce(max(generation), 0) + 1 from control.publications),
                (select max(delivery_seq) from control.deliveries where status = 'transformed'),
                now()
            returning generation
            """
        ).fetchone()[0]
        before_commit()
        connection.commit()
    return generation
