"""The scenarios the lab can run, how each one unfolds, and what is hypothesised about it."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from failure_lab.domain import Batch, Delivery
from failure_lab.expectations import delivery_calendar
from failure_lab.faults import (
    damage_and_resend,
    delay_batch,
    deliver_in_order,
    replay_batch,
    withhold_batch,
)
from failure_lab.interruption import Interruption

# baseline and arrival-order are experimental controls, each vulnerable in its own way.
STRATEGIES = ("baseline", "resilient", "arrival-order")


@dataclass(frozen=True)
class Scenario:
    name: str
    incident: str | None
    description: str
    options: tuple[str, ...] = ()  # the experiment options that apply to it
    compared: tuple[str, ...] = ("baseline", "resilient")


@dataclass(frozen=True)
class Stage:
    """One step of a scenario: process the deliveries received by ``as_of``, then observe."""

    label: str
    upto: int  # how many deliveries that is
    as_of: datetime  # simulated time
    interruption: Interruption | None = None
    recovers: bool = False  # the stage at whose end things should be right again
    may_complete: bool = False  # the interruption may find that its point is already behind


SCENARIOS = {
    s.name: s
    for s in (
        Scenario("healthy", None, "Every batch is delivered exactly once."),
        Scenario(
            "duplicate-batch",
            "F01",
            "A batch that was already processed is delivered again.",
            ("replay_batch",),
        ),
        Scenario(
            "late-events",
            "F02",
            "A batch arrives after batches with newer events for the same orders.",
            ("late_batch",),
            ("baseline", "arrival-order", "resilient"),
        ),
        Scenario(
            "partial-write",
            "F04",
            "The pipeline dies while processing a delivery, and is then restarted twice.",
            ("fail_point", "fail_delivery", "fail_mode", "fail_times"),
        ),
        Scenario(
            "partial-delivery",
            "F03",
            "A batch is damaged in transit, and its producer sends it again at the end.",
            ("damage", "damage_batch"),
        ),
        Scenario(
            "missing-delivery",
            "F03",
            "An announced batch does not arrive, and its deadline passes.",
            ("missing_batch", "arrival"),
        ),
    )
}


def default_options(scenario: str, batch_count: int) -> dict:
    middle = (batch_count + 1) // 2
    return {
        "healthy": {},
        "duplicate-batch": {"replay_batch": middle},
        "late-events": {"late_batch": middle},
        "partial-write": {
            "fail_point": "after-bronze",
            "fail_delivery": middle,
            "fail_mode": "kill",
            "fail_times": 1,
        },
        "partial-delivery": {"damage": "partial", "damage_batch": middle},
        "missing-delivery": {"missing_batch": middle, "arrival": "after-deadline"},
    }[scenario]


def plan(
    scenario: str, batches: Sequence[Batch], options: dict
) -> tuple[list[Delivery], list[Stage]]:
    if scenario == "missing-delivery":
        return _plan_missing_delivery(batches, options)
    deliveries = deliver_in_order(batches)
    if scenario == "duplicate-batch":
        deliveries = replay_batch(deliveries, options["replay_batch"])
    elif scenario == "late-events":
        deliveries = delay_batch(batches, options["late_batch"])
    elif scenario == "partial-delivery":
        deliveries = damage_and_resend(deliveries, options["damage_batch"], options["damage"])

    def stage(label: str, upto: int = len(deliveries), **details) -> Stage:
        return Stage(label, upto, deliveries[upto - 1].received_at, **details)

    all_but_last = len(deliveries) - 1
    if scenario == "late-events":
        return deliveries, [
            stage("before late batch", all_but_last),
            stage("after late batch", recovers=True),
            stage("after rerun"),
        ]
    if scenario == "partial-delivery":
        return deliveries, [
            stage("before resend", all_but_last),
            stage("after resend", recovers=True),
        ]
    if scenario == "partial-write":
        interruption = _interruption(options, len(deliveries))
        times = options.get("fail_times", 1)
        if times < 1:
            raise ValueError("fail times must be at least 1")
        return deliveries, [
            stage("after interruption", interruption=interruption),
            *(
                stage(f"after interruption {n}", interruption=interruption, may_complete=True)
                for n in range(2, times + 1)
            ),
            stage("after recovery", recovers=True),
            stage("after second recovery"),
        ]
    return deliveries, [stage("final")]


def _interruption(options: dict, delivery_count: int) -> Interruption:
    if not 1 <= options["fail_delivery"] <= delivery_count:
        raise ValueError(f"fail delivery must be between 1 and {delivery_count}")
    return Interruption(options["fail_delivery"], options["fail_point"], options["fail_mode"])


def _plan_missing_delivery(
    batches: Sequence[Batch], options: dict
) -> tuple[list[Delivery], list[Stage]]:
    calendar = delivery_calendar([batch.batch_id for batch in batches])
    position = options["missing_batch"]
    deliveries = withhold_batch(batches, calendar, position, options["arrival"])
    missing = calendar[position - 1]

    def stage(label: str, as_of: datetime, **details) -> Stage:
        return Stage(label, sum(d.received_at <= as_of for d in deliveries), as_of, **details)

    last_on_time = max(d.received_at for d in deliveries if d.injected_fault is None)
    after_deadline = max(missing.missing_after, last_on_time) + timedelta(minutes=1)
    stages = [
        stage("before deadline", missing.expected_at + timedelta(hours=1)),
        stage("after deadline", after_deadline),
    ]
    if options["arrival"] == "after-deadline":
        stages.append(stage("after arrival", deliveries[-1].received_at, recovers=True))
    return deliveries, stages


def expected_integrity(scenario: str, strategy: str, options: dict, delivery_count: int) -> str:
    """The hypothesis under test: is the final state correct?"""
    if scenario == "missing-delivery" and options["arrival"] == "never":
        return "violated"  # no strategy can produce data that it never received
    if strategy == "resilient" or scenario == "healthy":
        return "conformant"
    if scenario == "duplicate-batch":
        return "violated"
    if scenario in ("late-events", "missing-delivery"):
        # The baseline picks the highest sequence, so arrival order does not matter to it.
        return "violated" if strategy == "arrival-order" else "conformant"
    if scenario == "partial-delivery":
        if strategy == "arrival-order" and options["damage_batch"] < delivery_count - 1:
            return "violated"  # the resend is also late
        # The resend is appended to whatever was loaded before. It only adds up if that was nothing.
        return "conformant" if options["damage"] == "missing-file" else "violated"
    # partial-write. Resuming skips whatever reached Bronze, so the interrupted delivery
    # is lost if dbt had not started. If only Gold was missing, the next delivery rebuilds it.
    if options["fail_point"] == "after-bronze":
        return "violated"
    if options["fail_point"] == "after-silver" and options["fail_delivery"] == delivery_count:
        return "violated"
    return "conformant"
