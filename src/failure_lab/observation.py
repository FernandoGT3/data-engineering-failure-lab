"""Judges the state consumers can see at a given moment, complete or not.

A visible state can be old and still be right. So it is compared not only with the ground truth of
everything received so far, but also with the ground truth after each earlier delivery:

* it matches the latest one: consistent and current;
* it matches an earlier one: consistent, but some deliveries behind;
* it matches none: inconsistent, a state that never existed in the source.
"""

import hashlib
from collections import Counter
from collections.abc import Sequence

from failure_lab.domain import Delivery
from failure_lab.oracle import derive_ground_truth
from failure_lab.validation import State, compare_states, summarize


def observe(visible: State, received: Sequence[Delivery], source_events: int) -> dict:
    current = _truth_after(received)
    divergences = compare_states(current, visible)
    behind = 0 if not divergences else None
    if divergences:
        for count in range(len(received) - 1, -1, -1):
            if not compare_states(_truth_after(received[:count]), visible):
                behind = len(received) - count
                break
    visible_events = {row[0] for row in visible["order_events"]}
    return {
        "deliveries_received": len(received),
        "consistent": behind is not None,
        "deliveries_behind": behind,
        # Two different gaps: received by the pipeline but not visible, and not received at all.
        "events_not_received": source_events - len(current["order_events"]),
        "events_missing": sum(row[0] not in visible_events for row in current["order_events"]),
        "visible": summarize(visible),
        "state_sha256": _fingerprint(visible),
        "divergence_counts": dict(
            sorted(Counter(f"{d.relation}.{d.kind}" for d in divergences).items())
        ),
    }


def _truth_after(received: Sequence[Delivery]) -> State:
    """What the producer had meant to be known by then, whatever actually arrived."""
    return derive_ground_truth({d.batch.content_sha256: d.batch for d in received}.values())


def _fingerprint(state: State) -> str:
    canonical = repr([(name, sorted(rows, key=str)) for name, rows in sorted(state.items())])
    return hashlib.sha256(canonical.encode()).hexdigest()
