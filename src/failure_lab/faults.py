"""Fault injection. Faults rewrite the delivery plan; they never touch anything outside a run."""

from collections.abc import Sequence
from datetime import datetime, timedelta

from failure_lab.domain import Batch, Delivery

FIRST_RECEIPT = datetime(2025, 1, 10)


def deliver_in_order(batches: Sequence[Batch]) -> list[Delivery]:
    """The fault-free plan: every batch arrives exactly once, one simulated hour apart."""
    return [Delivery(seq, batch, _received_at(seq)) for seq, batch in enumerate(batches, start=1)]


def replay_batch(deliveries: Sequence[Delivery], position: int) -> list[Delivery]:
    """F01: after all deliveries, the batch at 1-based ``position`` arrives again, unchanged."""
    if not 1 <= position <= len(deliveries):
        raise ValueError(f"replay batch must be between 1 and {len(deliveries)}, got {position}")
    seq = len(deliveries) + 1
    replayed = Delivery(seq, deliveries[position - 1].batch, _received_at(seq), "F01")
    return [*deliveries, replayed]


def _received_at(delivery_seq: int) -> datetime:
    return FIRST_RECEIPT + timedelta(hours=delivery_seq)
