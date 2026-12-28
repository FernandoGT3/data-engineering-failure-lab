"""The calendar of expected deliveries, and what can be said about each one at a given time.

The producer announces the calendar in advance. It is the only way to notice a batch that never
arrives: no file, no manifest and no row can reveal it.
"""

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

CALENDAR_NAME = "expected_deliveries.json"
FIRST_DAY = datetime(2025, 1, 10)
INTERVAL = timedelta(hours=1)
TOLERANCE = timedelta(minutes=30)  # a delay nobody needs to know about
DEADLINE = timedelta(hours=3)  # after this, the delivery is considered missing

# Worth an alert. "refused" is reported when the delivery is verified, not here.
ALERTS = ("late", "missing")


@dataclass(frozen=True)
class Expectation:
    batch_id: str
    expected_at: datetime
    late_after: datetime
    missing_after: datetime


@dataclass(frozen=True)
class Arrival:
    batch_id: str
    received_at: datetime
    accepted: bool


def delivery_calendar(batch_ids: Sequence[str]) -> list[Expectation]:
    calendar = []
    for position, batch_id in enumerate(batch_ids, start=1):
        due = FIRST_DAY + position * INTERVAL
        calendar.append(Expectation(batch_id, due, due + TOLERANCE, due + DEADLINE))
    return calendar


def assess(
    calendar: Sequence[Expectation], arrivals: Sequence[Arrival], now: datetime
) -> dict[str, dict]:
    """The state of every batch that was announced or that arrived, as of ``now``.

    A batch in neither group is absent from the answer: nothing can be claimed about it, least of
    all that it is missing.
    """
    arrivals = [a for a in arrivals if a.received_at <= now]
    announced = {e.batch_id: _assess_one(e, arrivals, now) for e in calendar}
    unannounced = {
        a.batch_id: {"state": "unannounced", "received_at": a.received_at.isoformat()}
        for a in arrivals
        if a.batch_id not in announced
    }
    return announced | unannounced


def state_of(states: dict[str, dict], batch_id: str) -> str:
    """``unknown`` means that nobody announced the batch and nothing was received from it."""
    return states.get(batch_id, {"state": "unknown"})["state"]


def _assess_one(expected: Expectation, arrivals: Sequence[Arrival], now: datetime) -> dict:
    mine = [a for a in arrivals if a.batch_id == expected.batch_id]
    accepted = min((a.received_at for a in mine if a.accepted), default=None)
    refused = min((a.received_at for a in mine if not a.accepted), default=None)
    if accepted is not None:
        overdue = accepted > expected.missing_after
        recovered = overdue or (refused is not None and refused < accepted)
        state = "recovered" if recovered else "received"
    elif refused is not None:
        state = "refused"
    elif now < expected.expected_at:
        state = "not_due"
    elif now <= expected.late_after:
        state = "due"
    elif now <= expected.missing_after:
        state = "late"
    else:
        state = "missing"
    received_at = accepted or refused
    return {
        "state": state,
        "expected_at": expected.expected_at.isoformat(),
        "received_at": received_at.isoformat() if received_at else None,
        "on_time": None if received_at is None else received_at <= expected.late_after,
    }


def write_calendar(run_dir: Path, calendar: Sequence[Expectation]) -> None:
    rows = [
        {
            "batch_id": e.batch_id,
            "expected_at": e.expected_at.isoformat(),
            "late_after": e.late_after.isoformat(),
            "missing_after": e.missing_after.isoformat(),
        }
        for e in calendar
    ]
    (run_dir / CALENDAR_NAME).write_text(json.dumps(rows, indent=2) + "\n")


def read_calendar(run_dir: Path) -> list[Expectation]:
    return [
        Expectation(
            row["batch_id"],
            *(datetime.fromisoformat(row[k]) for k in ("expected_at", "late_after")),
            datetime.fromisoformat(row["missing_after"]),
        )
        for row in json.loads((run_dir / CALENDAR_NAME).read_text())
    ]
