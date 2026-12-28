"""Independent ground truth.

The oracle folds the events *as the producer emitted them*, before any fault is injected, with
plain Python objects. It shares no code, SQL or intermediate result with the dbt models, and it
never sees deliveries: it has no notion of a duplicate, so it cannot get deduplication wrong in
the same way the pipeline might. The oracle itself is checked against hand-written files in
``fixtures/``.
"""

from collections.abc import Iterable
from dataclasses import astuple

from failure_lab.domain import Batch, OrderEvent
from failure_lab.validation import State


def derive_ground_truth(batches: Iterable[Batch]) -> State:
    events = [event for batch in batches for event in batch.events]
    _require_unambiguous(events)

    current: dict[str, OrderEvent] = {}
    for event in events:
        known = current.get(event.order_id)
        if known is None or event.sequence > known.sequence:
            current[event.order_id] = event

    orders = []
    days: dict = {}
    for order in current.values():
        if order.event_type == "order_paid":
            status = "paid"
        elif order.event_type == "order_cancelled":
            status = "cancelled"
        else:
            status = "placed"
        orders.append(
            (
                order.order_id,
                status,
                order.sequence,
                order.event_id,
                order.order_date,
                order.amount_cents,
                False,
            )
        )
        day = days.setdefault(order.order_date, [0, 0, 0, 0])
        day[0] += 1
        if status == "paid":
            day[1] += 1
            day[3] += order.amount_cents
        elif status == "cancelled":
            day[2] += 1

    return {
        "order_events": [astuple(event) for event in events],
        "orders": orders,
        "daily_revenue": [(day, *totals) for day, totals in days.items()],
        "quarantined_events": [],
    }


def _require_unambiguous(events: list[OrderEvent]) -> None:
    """Refuse a source for which "the correct state" is not well defined."""
    if len({e.event_id for e in events}) != len(events):
        raise ValueError("source events reuse an event_id; ground truth would be ambiguous")
    if len({(e.order_id, e.sequence) for e in events}) != len(events):
        raise ValueError("source events reuse an order sequence; ground truth would be ambiguous")
