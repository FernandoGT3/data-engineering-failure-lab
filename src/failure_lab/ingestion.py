"""Landing files and the append-only Bronze layer."""

import hashlib
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import duckdb

from failure_lab.database import connect
from failure_lab.domain import EVENT_COLUMNS, Batch, Delivery

_EVENT_TYPES_SQL = {
    "event_id": "varchar",
    "order_id": "varchar",
    "event_type": "varchar",
    "sequence": "integer",
    "occurred_at": "timestamp",
    "order_date": "date",
    "amount_cents": "bigint",
}


@dataclass(frozen=True)
class LandedFile:
    path: Path
    sha256: str
    rows: int


def publish_batch(batch: Batch, path: Path) -> None:
    """Write a batch as the producer would: one Parquet file, no delivery metadata inside."""
    columns = ", ".join(
        f"unnest(${name}::{_EVENT_TYPES_SQL[name]}[]) as {name}" for name in EVENT_COLUMNS
    )
    values = {name: [getattr(e, name) for e in batch.events] for name in EVENT_COLUMNS}
    # A single thread keeps row order, and therefore the file's bytes, deterministic.
    with duckdb.connect(config={"threads": 1}) as connection:
        connection.execute(f"create table batch as select {columns}", values)
        connection.execute(f"copy batch to '{_quoted(path)}' (format parquet)")


def land_delivery(delivery: Delivery, landing: Path) -> LandedFile:
    """Write what arrived. Files are deterministic, so a replayed batch yields identical bytes.

    A file that already landed is kept: a resumed attempt works with the original evidence.
    """
    path = landing / f"{delivery.delivery_seq:04d}-{delivery.batch.batch_id}.parquet"
    if not path.exists():
        partial_file = path.with_suffix(".tmp")
        publish_batch(delivery.batch, partial_file)
        partial_file.rename(path)  # atomic, so an existing file is always a finished one
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return LandedFile(path, digest, len(delivery.batch.events))


def create_bronze(database: Path) -> None:
    columns = ", ".join(f"{name} {_EVENT_TYPES_SQL[name]} not null" for name in EVENT_COLUMNS)
    with connect(database) as connection:
        connection.execute("create schema if not exists bronze")
        connection.execute(
            """
            create table if not exists bronze.deliveries (
                delivery_seq integer primary key,
                batch_id varchar not null,
                received_at timestamp not null,
                file_name varchar not null,
                file_sha256 varchar not null,
                row_count integer not null
            )
            """
        )
        connection.execute(
            "create table if not exists bronze.order_events "
            f"(delivery_seq integer not null, {columns})"
        )


def is_in_bronze(database: Path, delivery_seq: int) -> bool:
    with connect(database) as connection:
        return connection.execute(
            "select count(*) > 0 from bronze.deliveries where delivery_seq = ?", [delivery_seq]
        ).fetchone()[0]


def load_bronze(
    database: Path,
    delivery: Delivery,
    landed: LandedFile,
    before_commit: Callable[[], None] = lambda: None,
) -> None:
    """Append one delivery, atomically. Bronze records what arrived and never deduplicates."""
    columns = ", ".join(EVENT_COLUMNS)
    with connect(database) as connection:
        connection.begin()
        connection.execute(
            "insert into bronze.deliveries values (?, ?, ?, ?, ?, ?)",
            [
                delivery.delivery_seq,
                delivery.batch.batch_id,
                delivery.received_at,
                landed.path.name,
                landed.sha256,
                landed.rows,
            ],
        )
        connection.execute(
            f"insert into bronze.order_events (delivery_seq, {columns}) "
            f"select ?, {columns} from read_parquet(?)",
            [delivery.delivery_seq, str(landed.path)],
        )
        before_commit()
        connection.commit()


def _quoted(path: Path) -> str:
    return str(path).replace("'", "''")
