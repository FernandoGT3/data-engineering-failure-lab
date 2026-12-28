"""Fault injection. Faults rewrite the delivery plan; they never touch anything outside a run."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path

from failure_lab.domain import Batch, Delivery
from failure_lab.expectations import FIRST_DAY, INTERVAL, Expectation

ARRIVALS = ("after-deadline", "never")
DAMAGES = (
    "partial",  # the file has only the first half of the events
    "missing-file",  # the manifest arrives, the file does not
    "altered",  # right number of events, one wrong amount
    "missing-manifest",  # the file is intact, but nothing proves it
    "invalid-manifest",  # the manifest is cut off halfway
)


@dataclass(frozen=True)
class Drift:
    """What a producer changed, as the query that turns the agreed columns into the sent ones."""

    select: str
    schema_version: int = 1  # what its manifest declares


DRIFTS = {
    # Compatible, and announced as version 2, which the pipeline knows.
    "optional-field": Drift("*, 'web' as channel", 2),
    # Harmless in practice, but nobody announced it.
    "undeclared-field": Drift("*, 'web' as channel"),
    "removed-field": Drift("* exclude (amount_cents)"),
    "renamed-field": Drift("* rename (amount_cents as amount)"),
    # The name stays, but the amount is now a decimal in currency units: 123.45 instead of 12345.
    "changed-type": Drift("* replace ((amount_cents / 100)::decimal(12, 2) as amount_cents)"),
    # Same names and types. Only the version tells that amounts now include 15.00 for shipping.
    "unsupported-version": Drift("* replace (amount_cents + 1500 as amount_cents)", 3),
    # The same change of meaning, and not even the version tells.
    "changed-meaning": Drift("* replace (amount_cents + 1500 as amount_cents)"),
}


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


def delay_batch(batches: Sequence[Batch], position: int) -> list[Delivery]:
    """F02: one batch arrives after all the others. Nothing is lost, repeated or altered."""
    if not 1 <= position < len(batches):
        raise ValueError(
            f"late batch must be between 1 and {len(batches) - 1}, got {position}: "
            "the last batch cannot arrive late"
        )
    late = batches[position - 1]
    deliveries = deliver_in_order([*(b for b in batches if b is not late), late])
    return [*deliveries[:-1], replace(deliveries[-1], injected_fault="F02")]


def withhold_batch(
    batches: Sequence[Batch], calendar: Sequence[Expectation], position: int, arrival: str
) -> list[Delivery]:
    """F03: one batch does not arrive when announced. Nothing is delivered in its place."""
    if len(batches) < 2 or not 1 <= position <= len(batches):
        raise ValueError(
            f"missing batch must be between 1 and {len(batches)}, out of at least 2 batches"
        )
    if arrival not in ARRIVALS:
        raise ValueError(f"unknown arrival: {arrival}")
    on_time = [
        (batch, expected.expected_at)
        for batch, expected in zip(batches, calendar, strict=True)
        if expected is not calendar[position - 1]
    ]
    deliveries = [Delivery(seq, b, at) for seq, (b, at) in enumerate(on_time, start=1)]
    if arrival == "after-deadline":
        overdue = max(calendar[position - 1].missing_after, on_time[-1][1]) + timedelta(hours=2)
        late = Delivery(len(deliveries) + 1, batches[position - 1], overdue, "F03")
        deliveries.append(late)
    return deliveries


def damage_and_resend(deliveries: Sequence[Delivery], position: int, damage: str) -> list[Delivery]:
    """F03: one delivery is damaged in transit; after all the others, its batch is sent again."""
    if not 1 <= position <= len(deliveries):
        raise ValueError(f"damaged batch must be between 1 and {len(deliveries)}, got {position}")
    if damage not in DAMAGES:
        raise ValueError(f"unknown damage: {damage}")
    original = deliveries[position - 1]
    if damage == "partial" and len(original.batch.events) < 2:
        raise ValueError(f"{original.batch.batch_id} has a single event, so it cannot be partial")
    damaged = replace(original, injected_fault="F03", damage=damage)
    seq = len(deliveries) + 1
    return [
        *(damaged if d is original else d for d in deliveries),
        Delivery(seq, original.batch, _received_at(seq)),
    ]


def drift_schema(deliveries: Sequence[Delivery], position: int, drift: str) -> list[Delivery]:
    """F05: the producer changes the schema of a batch.

    A compatible change is permanent: every later batch has it too. An incompatible one is a
    mistake: the producer goes back to the agreed schema, and sends that batch again at the end.
    """
    if not 1 <= position <= len(deliveries):
        raise ValueError(f"drift batch must be between 1 and {len(deliveries)}, got {position}")
    if drift not in DRIFTS:
        raise ValueError(f"unknown drift: {drift}")
    if drift == "optional-field":
        return [
            replace(d, injected_fault="F05", drift=drift) if d.delivery_seq >= position else d
            for d in deliveries
        ]
    original = deliveries[position - 1]
    drifted = replace(original, injected_fault="F05", drift=drift)
    seq = len(deliveries) + 1
    return [
        *(drifted if d is original else d for d in deliveries),
        Delivery(seq, original.batch, _received_at(seq)),
    ]


def apply_damage(
    damage: str, batch: Batch, data: Path, manifest: Path, write: Callable[[Batch, Path], None]
) -> None:
    """Change the files of one delivery, after the producer wrote them and before they land."""
    if damage == "partial":
        write(replace(batch, events=batch.events[: len(batch.events) // 2]), data)
    elif damage == "missing-file":
        data.unlink()
    elif damage == "altered":
        *others, last = batch.events
        wrong = replace(last, amount_cents=last.amount_cents + 100_000)
        write(replace(batch, events=(*others, wrong)), data)
    elif damage == "missing-manifest":
        manifest.unlink()
    elif damage == "invalid-manifest":
        text = manifest.read_text()
        manifest.write_text(text[: len(text) // 2])


def _received_at(delivery_seq: int) -> datetime:
    return FIRST_DAY + delivery_seq * INTERVAL
