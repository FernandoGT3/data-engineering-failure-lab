"""Runs driven by a simulated clock, for a supervisor that has to discover what there is to do.

A normal run knows its scenario and goes through it at once. A live run stands still until someone
moves its clock. What has arrived, and what is overdue, then follows from the clock and the calendar
alone, and never from how the scenario will unfold.
"""

import json
import os
from datetime import datetime
from pathlib import Path

from failure_lab.expectations import ALERTS, FIRST_DAY, Arrival, assess, read_calendar
from failure_lab.experiment import Experiment

CLOCK_NAME = "clock.json"


def start_clock(run_dir: Path) -> None:
    _write(run_dir, FIRST_DAY)


def read_clock(run_dir: Path) -> datetime | None:
    """``None`` for a run that is not driven by a clock."""
    try:
        return datetime.fromisoformat(json.loads((run_dir / CLOCK_NAME).read_text())["now"])
    except FileNotFoundError:
        return None


def move_clock(run_dir: Path, now: datetime) -> None:
    current = read_clock(run_dir)
    if current is None:
        raise ValueError(f"{run_dir.name} is not driven by a clock")
    if now < current:
        raise ValueError(f"the clock is at {current.isoformat()} and cannot go back")
    _write(run_dir, now)


def situation(run_dir: Path, experiment: Experiment, now: datetime) -> str:
    """Names what there is to react to. It changes only if something arrived or became overdue.

    Used as Dagster's run key: evaluating the sensor again does not launch the same work again.
    """
    received = [d for d in experiment.deliveries if d.received_at <= now]
    arrivals = [Arrival(d.batch.batch_id, d.received_at, True) for d in received]
    states = assess(read_calendar(run_dir), arrivals, now)
    overdue = [f"{b}-{s['state']}" for b, s in sorted(states.items()) if s["state"] in ALERTS]
    return ":".join([run_dir.name, f"{len(received)}-received", *overdue])


def _write(run_dir: Path, now: datetime) -> None:
    temporary = run_dir / f".{CLOCK_NAME}.tmp"
    temporary.write_text(json.dumps({"now": now.isoformat()}) + "\n")
    os.replace(temporary, run_dir / CLOCK_NAME)
