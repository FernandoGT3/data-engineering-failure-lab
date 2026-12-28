"""Progress and publication state of the resilient strategy.

Everything here lives in the same database as the data, so that "these tables were published" and
"publication N exists" can be committed together.
"""

from collections.abc import Callable, Sequence
from datetime import datetime
from pathlib import Path

from failure_lab.database import connect
from failure_lab.expectations import Arrival

PUBLISHED_RELATIONS = ("order_events", "orders", "daily_revenue", "quarantined_events")


def create_control(database: Path) -> None:
    with connect(database) as connection:
        connection.execute("create schema if not exists control")
        connection.execute("create schema if not exists published")
        connection.execute(
            """
            create table if not exists control.deliveries (
                delivery_seq integer primary key,
                batch_id varchar not null,
                status varchar not null check (
                    status in (
                        'accepted', 'transformed', 'suspect', 'rejected', 'unverifiable'
                    )
                ),
                reasons varchar[] not null,
                received_at timestamp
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
    with connect(database) as connection:
        row = connection.execute(
            "select status from control.deliveries where delivery_seq = ?", [delivery_seq]
        ).fetchone()
    return row[0] if row else None


def record_status(
    database: Path,
    delivery_seq: int,
    batch_id: str,
    status: str,
    reasons: Sequence[str] = (),
    received_at: datetime | None = None,
) -> None:
    with connect(database) as connection:
        connection.execute(
            "insert or replace into control.deliveries values (?, ?, ?, ?, ?)",
            [delivery_seq, batch_id, status, list(reasons), received_at],
        )


def known_arrivals(database: Path) -> list[Arrival]:
    with connect(database) as connection:
        rows = connection.execute(
            "select batch_id, received_at, status in ('accepted', 'suspect', 'transformed') "
            "from control.deliveries where received_at is not null order by delivery_seq"
        ).fetchall()
    return [Arrival(*row) for row in rows]


def published_through(database: Path) -> int:
    """The last delivery included in what consumers see; 0 if nothing was ever published."""
    with connect(database) as connection:
        return connection.execute(
            "select coalesce(max(through_delivery_seq), 0) from control.publications"
        ).fetchone()[0]


def publication_blockers(database: Path) -> list[dict]:
    """The deliveries that make the working state incomplete, or unknown.

    A refused delivery stops blocking once a later delivery of the same batch is transformed. An
    accepted delivery blocks until it is transformed itself, because its models may be half done. A
    suspect one does too: its models ran, and the dbt tests rejected what they produced.
    """
    with connect(database) as connection:
        rows = connection.execute(
            """
            select delivery_seq, batch_id, status
            from control.deliveries as blocker
            where status in ('accepted', 'suspect')
                or (
                    status in ('rejected', 'unverifiable')
                    and not exists (
                        select 1
                        from control.deliveries as resent
                        where resent.batch_id = blocker.batch_id
                            and resent.delivery_seq > blocker.delivery_seq
                            and resent.status = 'transformed'
                    )
                )
            order by delivery_seq
            """
        ).fetchall()
    return [dict(zip(("delivery_seq", "batch_id", "status"), row, strict=True)) for row in rows]


def publish(database: Path, before_commit: Callable[[], None]) -> int:
    """Replace what consumers see with the working state, in one transaction."""
    with connect(database) as connection:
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
