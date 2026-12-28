"""Synthetic order events, fully determined by (seed, orders, batches)."""

import random
from dataclasses import dataclass
from datetime import datetime, timedelta

from failure_lab.domain import Batch, OrderEvent

EPOCH = datetime(2025, 1, 1)


@dataclass(frozen=True)
class _Draft:
    occurred_at: datetime
    order_id: str
    sequence: int
    event_type: str
    placed_at: datetime
    amount_cents: int


def generate_batches(seed: int, orders: int, batches: int) -> list[Batch]:
    if batches < 1:
        raise ValueError("batches must be at least 1")
    if orders < batches:
        raise ValueError("orders must be at least the number of batches, so none is empty")

    rng = random.Random(seed)
    drafts = [draft for n in range(1, orders + 1) for draft in _order_lifecycle(rng, n)]
    drafts.sort(key=lambda d: (d.occurred_at, d.order_id, d.sequence))
    events = [
        OrderEvent(
            event_id=f"evt-{n:06d}",
            order_id=d.order_id,
            event_type=d.event_type,
            sequence=d.sequence,
            occurred_at=d.occurred_at,
            order_date=d.placed_at.date(),
            amount_cents=d.amount_cents,
        )
        for n, d in enumerate(drafts, start=1)
    ]
    bounds = [len(events) * i // batches for i in range(batches + 1)]
    return [
        Batch(f"batch-{i + 1:03d}", tuple(events[bounds[i] : bounds[i + 1]]))
        for i in range(batches)
    ]


def _order_lifecycle(rng: random.Random, number: int) -> list[_Draft]:
    placed_at = EPOCH + timedelta(minutes=rng.randrange(5 * 24 * 60))
    amount = rng.randrange(500, 50_000)
    steps = [("order_placed", amount)]
    while rng.random() < 0.35:
        amount = rng.randrange(500, 50_000)
        steps.append(("order_updated", amount))
    outcome = rng.random()
    if outcome < 0.70:
        steps.append(("order_paid", amount))
    elif outcome < 0.85:
        steps.append(("order_cancelled", amount))

    drafts = []
    occurred_at = placed_at
    for sequence, (event_type, value) in enumerate(steps, start=1):
        drafts.append(
            _Draft(occurred_at, f"ord-{number:05d}", sequence, event_type, placed_at, value)
        )
        occurred_at += timedelta(minutes=rng.randrange(30, 24 * 60))
    return drafts
