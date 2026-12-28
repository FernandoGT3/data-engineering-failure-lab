"""The scenarios the lab can run, how each one unfolds, and what is hypothesised about it."""

from collections.abc import Sequence
from dataclasses import dataclass

from failure_lab.domain import Batch, Delivery
from failure_lab.faults import damage_and_resend, deliver_in_order, replay_batch
from failure_lab.interruption import Interruption

STRATEGIES = ("baseline", "resilient")


@dataclass(frozen=True)
class Scenario:
    name: str
    incident: str | None
    description: str
    options: tuple[str, ...] = ()  # the experiment options that apply to it


@dataclass(frozen=True)
class Stage:
    """One attempt to process the first ``upto`` deliveries, followed by an observation."""

    label: str
    upto: int
    interruption: Interruption | None = None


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
            "partial-write",
            "F04",
            "The pipeline dies while processing a delivery, and is then restarted twice.",
            ("fail_point", "fail_delivery", "fail_mode"),
        ),
        Scenario(
            "partial-delivery",
            "F03",
            "A batch is damaged in transit, and its producer sends it again at the end.",
            ("damage", "damage_batch"),
        ),
    )
}


def default_options(scenario: str, batch_count: int) -> dict:
    middle = (batch_count + 1) // 2
    return {
        "healthy": {},
        "duplicate-batch": {"replay_batch": middle},
        "partial-write": {
            "fail_point": "after-bronze",
            "fail_delivery": middle,
            "fail_mode": "kill",
        },
        "partial-delivery": {"damage": "partial", "damage_batch": middle},
    }[scenario]


def plan(
    scenario: str, batches: Sequence[Batch], options: dict
) -> tuple[list[Delivery], list[Stage]]:
    deliveries = deliver_in_order(batches)
    if scenario == "duplicate-batch":
        deliveries = replay_batch(deliveries, options["replay_batch"])
    everything = len(deliveries)
    if scenario == "partial-write":
        if not 1 <= options["fail_delivery"] <= everything:
            raise ValueError(f"fail delivery must be between 1 and {everything}")
        interruption = Interruption(
            options["fail_delivery"], options["fail_point"], options["fail_mode"]
        )
        return deliveries, [
            Stage("after interruption", everything, interruption),
            Stage("after recovery", everything),
            Stage("after second recovery", everything),
        ]
    if scenario == "partial-delivery":
        deliveries = damage_and_resend(deliveries, options["damage_batch"], options["damage"])
        return deliveries, [
            Stage("before resend", everything),
            Stage("after resend", everything + 1),
        ]
    return deliveries, [Stage("final", everything)]


def expected_integrity(scenario: str, strategy: str, options: dict, delivery_count: int) -> str:
    """The hypothesis under test: is the final state correct?"""
    if strategy == "resilient" or scenario == "healthy":
        return "conformant"
    if scenario == "duplicate-batch":
        return "violated"
    if scenario == "partial-delivery":
        # The resend is appended to whatever was loaded before. It only adds up if that was nothing.
        return "conformant" if options["damage"] == "missing-file" else "violated"
    # partial-write, baseline. Resuming skips whatever reached Bronze, so the interrupted delivery
    # is lost if dbt had not started. If only Gold was missing, the next delivery rebuilds it.
    if options["fail_point"] == "after-bronze":
        return "violated"
    if options["fail_point"] == "after-silver" and options["fail_delivery"] == delivery_count:
        return "violated"
    return "conformant"
