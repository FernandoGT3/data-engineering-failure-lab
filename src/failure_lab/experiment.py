"""What an experiment is: a configuration, and everything that follows from it."""

import hashlib
import json
from dataclasses import asdict, dataclass

from failure_lab.domain import Delivery
from failure_lab.expectations import Expectation, delivery_calendar
from failure_lab.fixtures import load_fixture_batches
from failure_lab.generator import generate_batches
from failure_lab.oracle import derive_ground_truth
from failure_lab.scenarios import SCENARIOS, STRATEGIES, Stage, default_options, plan
from failure_lab.validation import State

# All but the first were added after phase 1, so they are only recorded, and only identify an
# experiment, when they apply.
SCENARIO_OPTIONS = (
    "replay_batch",
    "fail_point",
    "fail_delivery",
    "fail_mode",
    "fail_times",
    "damage",
    "damage_batch",
    "late_batch",
    "missing_batch",
    "arrival",
    "drift",
    "drift_batch",
    "update_key",
    "regression_from",
)


@dataclass(frozen=True)
class ExperimentConfig:
    scenario: str
    strategy: str
    source: str = "generated"  # or "fixture"
    seed: int | None = 42
    orders: int | None = 20
    batches: int | None = 5
    replay_batch: int | None = None
    fail_point: str | None = None
    fail_delivery: int | None = None
    fail_mode: str | None = None
    fail_times: int | None = None
    damage: str | None = None
    damage_batch: int | None = None
    late_batch: int | None = None
    missing_batch: int | None = None
    arrival: str | None = None
    drift: str | None = None
    drift_batch: int | None = None
    update_key: str | None = None
    regression_from: int | None = None

    def __post_init__(self) -> None:
        if self.scenario not in SCENARIOS:
            raise ValueError(f"unknown scenario: {self.scenario}")
        if self.strategy not in STRATEGIES:
            raise ValueError(f"unknown strategy: {self.strategy}")
        if self.source not in ("generated", "fixture"):
            raise ValueError(f"unknown source: {self.source}")
        for option in SCENARIO_OPTIONS:
            applies = option in SCENARIOS[self.scenario].options
            if getattr(self, option) is not None and not applies:
                raise ValueError(f"{option} does not apply to the {self.scenario} scenario")


@dataclass(frozen=True)
class Experiment:
    """A configuration with every implicit choice made explicit, and what follows from it."""

    resolved: dict
    truth: State
    calendar: list[Expectation]
    deliveries: list[Delivery]
    stages: list[Stage]


def prepare(config: ExperimentConfig) -> Experiment:
    if config.source == "fixture":
        batches = load_fixture_batches()
    else:
        batches = generate_batches(config.seed, config.orders, config.batches)
    # Known before any fault is planned, let alone before anything is delivered.
    calendar = delivery_calendar([batch.batch_id for batch in batches])
    resolved = resolve(asdict(config), len(batches))
    deliveries, stages = plan(config.scenario, batches, resolved)
    return Experiment(resolved, derive_ground_truth(batches), calendar, deliveries, stages)


def resolve(config: dict, batch_count: int) -> dict:
    """The configuration that a run is judged and compared by, with every default filled in."""
    resolved = dict(config)
    if resolved["source"] == "fixture":
        resolved |= {"seed": None, "orders": None, "batches": batch_count}
    for option, default in default_options(resolved["scenario"], batch_count).items():
        if resolved.get(option) is None:
            resolved[option] = default
    resolved = {
        name: value
        for name, value in resolved.items()
        if value is not None or name not in SCENARIO_OPTIONS[1:]
    }
    # fail_times=1 is what phase 2 always did, so it must not change an experiment's identity.
    if resolved.get("fail_times") == 1:
        del resolved["fail_times"]
    return resolved


def experiment_id(experiment: Experiment) -> str:
    """Same configuration and same inputs give the same id, across runs and machines."""
    inputs = [(d.delivery_seq, d.batch.content_sha256) for d in experiment.deliveries]
    identity = json.dumps([experiment.resolved, inputs], sort_keys=True)
    return hashlib.sha256(identity.encode()).hexdigest()[:12]
