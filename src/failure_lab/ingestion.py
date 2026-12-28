"""Landing files and the append-only Bronze layer."""

import shutil
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import duckdb

from failure_lab.contract import MANIFEST_NAME, count_rows, file_sha256, write_manifest
from failure_lab.database import connect
from failure_lab.domain import EVENT_COLUMNS, Batch, Delivery
from failure_lab.faults import DRIFTS, apply_damage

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
    sha256: str | None  # None if the file never arrived
    rows: int


def publish_batch(batch: Batch, path: Path, select: str | None = None) -> None:
    """Write a batch as the producer would: one Parquet file, no metadata inside.

    ``select`` is how a producer that no longer follows the agreed schema (F05) derives its columns.
    """
    columns = ", ".join(
        f"unnest(${name}::{_EVENT_TYPES_SQL[name]}[]) as {name}" for name in EVENT_COLUMNS
    )
    values = {name: [getattr(e, name) for e in batch.events] for name in EVENT_COLUMNS}
    # A single thread keeps row order, and therefore the file's bytes, deterministic.
    with duckdb.connect(config={"threads": 1}) as connection:
        connection.execute(f"create table batch as select {columns}", values)
        source = f"(select {select} from batch)" if select else "batch"
        connection.execute(f"copy {source} to '{_quoted(path)}' (format parquet)")


def land_delivery(delivery: Delivery, landing: Path) -> LandedFile:
    """Receive one delivery: the producer's file and manifest, as they are after transit.

    Files are deterministic, so a replayed batch yields identical bytes. A delivery that already
    landed is kept as it is: a resumed attempt works with the original evidence.
    """
    batch = delivery.batch
    delivery_id = f"{delivery.delivery_seq:04d}-{batch.batch_id}"
    directory = landing / delivery_id
    data_name = f"{batch.batch_id}.parquet"
    if not directory.exists():
        transit = landing / f".{delivery_id}.transit"
        shutil.rmtree(transit, ignore_errors=True)  # left behind by an attempt that died here
        transit.mkdir()
        data = transit / data_name
        drift = DRIFTS[delivery.drift] if delivery.drift else None
        publish_batch(batch, data, drift and drift.select)
        write_manifest(
            transit,
            delivery_id,
            batch.batch_id,
            data,
            len(batch.events),
            drift.schema_version if drift else 1,
        )
        if delivery.damage:
            apply_damage(delivery.damage, batch, data, transit / MANIFEST_NAME, write=publish_batch)
        transit.rename(directory)  # atomic: a delivery either has landed or has not
    path = directory / data_name
    if not path.exists():
        return LandedFile(path, None, 0)
    return LandedFile(path, file_sha256(path), count_rows(path))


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
                file_sha256 varchar,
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
        if landed.sha256 is not None:
            connection.execute(
                f"insert into bronze.order_events (delivery_seq, {columns}) "
                f"select ?, {columns} from read_parquet(?)",
                [delivery.delivery_seq, str(landed.path)],
            )
        before_commit()
        connection.commit()


def _quoted(path: Path) -> str:
    return str(path).replace("'", "''")
