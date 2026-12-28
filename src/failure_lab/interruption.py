"""F04: stops an attempt at a chosen point, either abruptly or with an exception."""

import os
import signal
from dataclasses import dataclass

FAIL_POINTS = (
    "before-bronze-commit",  # file received, Bronze rows written but not committed
    "after-bronze",  # Bronze committed, dbt not started
    "after-silver",  # every Silver model committed, Gold not started
    "before-publish",  # Gold committed; resilient: publication written but not committed
    "after-publish",  # publication committed, attempt not yet reported as finished
)
FAIL_MODES = ("kill", "exception")


class InjectedFault(RuntimeError):
    """A controlled exception raised on purpose by the lab."""


@dataclass(frozen=True)
class Interruption:
    delivery_seq: int
    point: str
    mode: str = "kill"

    def __post_init__(self) -> None:
        if self.point not in FAIL_POINTS:
            raise ValueError(f"unknown fail point: {self.point}")
        if self.mode not in FAIL_MODES:
            raise ValueError(f"unknown fail mode: {self.mode}")
        if self.point == "after-silver" and self.mode == "exception":
            # This point is inside a dbt invocation, and dbt hangs if a callback raises.
            raise ValueError("after-silver only supports --fail-mode kill")

    def strike(self, journal) -> None:
        journal.append(
            {
                "step": "fault-injected",
                "delivery_seq": self.delivery_seq,
                "point": self.point,
                "mode": self.mode,
            }
        )
        if self.mode == "exception":
            raise InjectedFault(f"{self.point}, delivery {self.delivery_seq}")
        # No cleanup, no exception handlers, no buffered writes: like a crash or the OOM killer.
        os.kill(os.getpid(), signal.SIGKILL)
