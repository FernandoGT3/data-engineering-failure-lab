"""Domain vocabulary: what an event, a batch and a delivery are.

The distinction that matters for incident F01:

* a **retransmission** repeats an ``event_id`` with identical content;
* a **legitimate update** is a *new* ``event_id`` for a known ``order_id``, with a higher
  ``sequence``;
* a **conflict** reuses an ``event_id`` with different content.
"""

import hashlib
import json
from dataclasses import astuple, dataclass, fields
from datetime import date, datetime

EVENT_TYPES = ("order_placed", "order_updated", "order_paid", "order_cancelled")


@dataclass(frozen=True)
class OrderEvent:
    """A full snapshot of an order, emitted by the source system when the order changes."""

    event_id: str  # identity of the event
    order_id: str  # identity of the business entity
    event_type: str
    sequence: int  # version of the order, assigned by the source; 1, 2, 3...
    occurred_at: datetime  # when it happened at the source (naive UTC)
    order_date: date  # business date of the order; constant across its events
    amount_cents: int  # order value as of this event

    def __post_init__(self) -> None:
        if self.event_type not in EVENT_TYPES:
            raise ValueError(f"unknown event type: {self.event_type!r}")


EVENT_COLUMNS = tuple(f.name for f in fields(OrderEvent))


@dataclass(frozen=True)
class Batch:
    """A group of events the producer published together."""

    batch_id: str
    events: tuple[OrderEvent, ...]

    @property
    def content_sha256(self) -> str:
        """Hash of the logical content, independent of the file format or its writer."""
        payload = json.dumps([self.batch_id, [astuple(e) for e in self.events]], default=str)
        return hashlib.sha256(payload.encode()).hexdigest()


@dataclass(frozen=True)
class Delivery:
    """One arrival of a batch. The same batch delivered twice is two deliveries."""

    delivery_seq: int
    batch: Batch
    received_at: datetime  # simulated clock, so that runs are reproducible
    injected_fault: str | None = None
    damage: str | None = None  # F03: what happens to the files in transit
    drift: str | None = None  # F05: what the producer changed about the schema
