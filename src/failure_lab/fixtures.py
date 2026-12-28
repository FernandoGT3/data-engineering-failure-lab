"""Small hand-written datasets, meant to be read and checked by a person."""

import csv
from datetime import date, datetime
from itertools import groupby
from pathlib import Path

from failure_lab.domain import Batch, OrderEvent
from failure_lab.paths import FIXTURES_DIR

ORDERS_SMALL = FIXTURES_DIR / "orders_small"


def load_fixture_batches(directory: Path = ORDERS_SMALL) -> list[Batch]:
    with (directory / "events.csv").open(newline="") as handle:
        rows = list(csv.DictReader(handle))
    return [
        Batch(batch_id, tuple(_parse_event(row) for row in group))
        for batch_id, group in groupby(rows, key=lambda row: row["batch_id"])
    ]


def _parse_event(row: dict[str, str]) -> OrderEvent:
    return OrderEvent(
        event_id=row["event_id"],
        order_id=row["order_id"],
        event_type=row["event_type"],
        sequence=int(row["sequence"]),
        occurred_at=datetime.fromisoformat(row["occurred_at"]),
        order_date=date.fromisoformat(row["order_date"]),
        amount_cents=int(row["amount_cents"]),
    )
