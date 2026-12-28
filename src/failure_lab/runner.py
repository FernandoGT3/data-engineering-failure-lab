"""Executes one experiment in its own directory and records what happened."""

import hashlib
import json
import platform
import secrets
import signal
import time
from collections import Counter
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path

from failure_lab.attempt import EXIT_INJECTED, run_in_new_process
from failure_lab.domain import Delivery
from failure_lab.fixtures import load_fixture_batches
from failure_lab.generator import generate_batches
from failure_lab.journal import Journal, read_journal
from failure_lab.metrics import detection, layer_state, measure
from failure_lab.observation import observe
from failure_lab.oracle import derive_ground_truth
from failure_lab.paths import DEFAULT_ARTIFACTS_DIR
from failure_lab.pipeline import consumer_schema, run_pipeline
from failure_lab.scenarios import (
    SCENARIOS,
    STRATEGIES,
    Stage,
    default_options,
    expected_integrity,
    plan,
)
from failure_lab.transform import probe_with_dbt_tests
from failure_lab.validation import RELATIONS, State, compare_states, read_state, summarize

RESULT_SCHEMA_VERSION = 2
MAX_RECORDED_DIVERGENCES = 50
# Added after phase 1, so they are only recorded, and only identify an experiment, when they apply.
SCENARIO_OPTIONS = (
    "replay_batch",
    "fail_point",
    "fail_delivery",
    "fail_mode",
    "damage",
    "damage_batch",
    "late_batch",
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
    damage: str | None = None
    damage_batch: int | None = None
    late_batch: int | None = None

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
    deliveries: list[Delivery]
    stages: list[Stage]


class AttemptFailed(RuntimeError):
    """An attempt ended in a way that the scenario did not ask for."""


def prepare(config: ExperimentConfig) -> Experiment:
    resolved = asdict(config)
    if config.source == "fixture":
        batches = load_fixture_batches()
        resolved |= {"seed": None, "orders": None, "batches": len(batches)}
    else:
        batches = generate_batches(config.seed, config.orders, config.batches)
    for option, default in default_options(config.scenario, len(batches)).items():
        if resolved[option] is None:
            resolved[option] = default
    resolved = {
        name: value
        for name, value in resolved.items()
        if value is not None or name not in SCENARIO_OPTIONS[1:]
    }
    deliveries, stages = plan(config.scenario, batches, resolved)
    return Experiment(resolved, derive_ground_truth(batches), deliveries, stages)


def run_experiment(config: ExperimentConfig, artifacts_dir: Path = DEFAULT_ARTIFACTS_DIR) -> dict:
    """Run one experiment and return its record, which is also saved as ``result.json``."""
    experiment = prepare(config)
    expected = experiment.truth

    started_at = datetime.now(UTC)
    run_id = (
        f"{started_at:%Y%m%dT%H%M%SZ}-{config.scenario}-{config.strategy}-{secrets.token_hex(3)}"
    )
    run_dir = artifacts_dir / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=False)  # never reuse another run's directory

    record = {
        "result_schema_version": RESULT_SCHEMA_VERSION,
        "run_id": run_id,
        "experiment_id": experiment_id(experiment),
        "scenario": config.scenario,
        "incident": SCENARIOS[config.scenario].incident,
        "strategy": config.strategy,
        "seed": experiment.resolved["seed"],
        "config": experiment.resolved,
        "environment": {
            "python": platform.python_version(),
            **{name: version(name) for name in ("duckdb", "dbt-core", "dbt-duckdb")},
        },
        "started_at": started_at.isoformat(),
        "deliveries": [],
        "execution_status": "failed",
        "integrity_status": "not_evaluated",
        "expected_integrity_status": expected_integrity(
            config.scenario, config.strategy, experiment.resolved, len(experiment.deliveries)
        ),
        "error": None,
        "duration_seconds": None,
        "expected": summarize(expected),
        "observed": None,
        "divergence_counts": {},
        "divergences": [],
        "attempts": [],
        "observations": [],
        "containment": "not_evaluated",
        "recovery": "not_evaluated",
        "detection": {},
        "metrics": {},
    }
    _write_json(run_dir / "config.json", asdict(config))
    _write_json(run_dir / "expected_state.json", _labelled(expected))

    database, schema = run_dir / "lab.duckdb", consumer_schema(config.strategy)
    observed = None
    try:
        for number, stage in enumerate(experiment.stages, start=1):
            _run_stage(run_dir, config, experiment, number, record["attempts"])
            previous, observed = observed, read_state(database, schema)
            received = _received(run_dir, experiment.deliveries)
            layers = layer_state(database, config.strategy)
            record["observations"].append(
                {
                    "label": stage.label,
                    "attempt": number,
                    **observe(observed, received, len(expected["order_events"])),
                    "revised_days": _revised_days(previous, observed),
                    "layers": layers,
                    "dbt_tests": _probe(run_dir, config.strategy, layers),
                }
            )
        record["execution_status"] = "succeeded"
    except Exception as error:  # an operational failure is a result, not a crash of the lab
        record["error"] = f"{type(error).__name__}: {error}"
    else:
        divergences = compare_states(expected, observed)
        record["integrity_status"] = "violated" if divergences else "conformant"
        record["observed"] = summarize(observed)
        record["divergence_counts"] = dict(
            sorted(Counter(f"{d.relation}.{d.kind}" for d in divergences).items())
        )
        record["divergences"] = [asdict(d) for d in divergences[:MAX_RECORDED_DIVERGENCES]]
        contained = all(o["consistent"] for o in record["observations"])
        record["containment"] = "contained" if contained else "exposed"
        record["recovery"] = (
            "not_applicable"
            if len(experiment.stages) == 1
            else "failed"
            if divergences
            else "succeeded"
        )
        _write_json(run_dir / "observed_state.json", _labelled(observed))

    record["duration_seconds"] = round(sum(a["duration_seconds"] for a in record["attempts"]), 3)
    journal = read_journal(run_dir / "journal.jsonl")
    record["deliveries"] = _completed_deliveries(journal)
    if record["execution_status"] == "succeeded":
        record["detection"] = detection(journal, record["attempts"], record["observations"])
        record["metrics"] = measure(database, config.strategy, journal, record["attempts"])
    _write_json(run_dir / "result.json", record)
    return record


def experiment_id(experiment: Experiment) -> str:
    """Same configuration and same inputs give the same id, across runs and machines."""
    inputs = [(d.delivery_seq, d.batch.content_sha256) for d in experiment.deliveries]
    identity = json.dumps([experiment.resolved, inputs], sort_keys=True)
    return hashlib.sha256(identity.encode()).hexdigest()[:12]


def _run_stage(
    run_dir: Path,
    config: ExperimentConfig,
    experiment: Experiment,
    number: int,
    attempts: list[dict],
) -> None:
    """Run one attempt. Raises unless it ended the way the stage says it should."""
    stage = experiment.stages[number - 1]
    # A scenario with an interruption runs every attempt in a new process, as a restart would.
    isolated = any(s.interruption for s in experiment.stages)
    attempt = {"attempt": number, "label": stage.label, "isolated_process": isolated}
    attempts.append(attempt)
    clock = time.perf_counter()
    try:
        if isolated:
            attempt["outcome"] = _run_isolated(run_dir, number)
        else:
            journal = Journal(run_dir / "journal.jsonl", number)
            run_pipeline(run_dir, config.strategy, experiment.deliveries[: stage.upto], journal)
            attempt["outcome"] = "completed"
    except Exception:
        attempt["outcome"] = "failed"
        raise
    finally:
        attempt["ended_at"] = datetime.now(UTC).isoformat()
        attempt["duration_seconds"] = round(time.perf_counter() - clock, 3)
        steps = [e for e in read_journal(run_dir / "journal.jsonl") if e["attempt"] == number]
        attempt["last_step"] = (
            {k: v for k, v in steps[-1].items() if k in ("step", "delivery_seq", "point", "mode")}
            if steps
            else None
        )

    wanted = "completed"
    if stage.interruption:
        wanted = "killed" if stage.interruption.mode == "kill" else "raised"
    if attempt["outcome"] != wanted:
        raise AttemptFailed(f"attempt {number} {attempt['outcome']}, but should have been {wanted}")


def _run_isolated(run_dir: Path, number: int) -> str:
    code = run_in_new_process(run_dir, number)
    if code == 0:
        return "completed"
    if code == EXIT_INJECTED:
        return "raised"
    if code == -signal.SIGKILL:
        return "killed"
    log = (run_dir / f"attempt-{number}.log").read_text()
    raise AttemptFailed(f"exit code {code}: {log[-500:]}")


def _probe(run_dir: Path, strategy: str, layers: dict) -> list[dict] | None:
    """The dbt tests of a control. The resilient pipeline runs its own before publishing."""
    if strategy == "resilient":
        return None
    return probe_with_dbt_tests(
        run_dir / "lab.duckdb", strategy, max(layers["bronze"], default=0), run_dir / "dbt"
    )


def _revised_days(previous: State | None, current: State) -> list:
    """Days whose indicators consumers had already seen, and that now have other values."""
    if previous is None:
        return []
    before = {row[0]: row for row in previous["daily_revenue"]}
    after = {row[0]: row for row in current["daily_revenue"]}
    return sorted(day for day in before.keys() & after.keys() if before[day] != after[day])


def _received(run_dir: Path, deliveries: Sequence[Delivery]) -> list[Delivery]:
    """The deliveries that had reached the landing zone when the last attempt ended."""
    seen = {
        e["delivery_seq"]
        for e in read_journal(run_dir / "journal.jsonl")
        if e["step"] == "received"
    }
    return [d for d in deliveries if d.delivery_seq in seen]


def _completed_deliveries(journal: list[dict]) -> list[dict]:
    completed = {e["delivery_seq"] for e in journal if e["step"] == "completed"}
    described = {}
    for entry in journal:
        if entry["step"] == "received" and entry["delivery_seq"] in completed:
            details = {k: v for k, v in entry.items() if k not in ("step", "at", "attempt")}
            described.setdefault(entry["delivery_seq"], details)
        elif entry["step"] == "verified" and entry["delivery_seq"] in described:
            described[entry["delivery_seq"]] |= {
                "verdict": entry["verdict"],
                "reasons": entry["reasons"],
            }
    return [described[seq] for seq in sorted(described)]


def _labelled(state: State) -> dict:
    return {
        name: [
            dict(zip(RELATIONS[name].columns, row, strict=True)) for row in sorted(rows, key=str)
        ]
        for name, rows in state.items()
    }


def _write_json(path: Path, content: dict) -> None:
    path.write_text(json.dumps(content, indent=2, default=str) + "\n")
