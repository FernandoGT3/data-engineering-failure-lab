"""Executes one experiment in its own directory and records what happened."""

import hashlib
import json
import platform
import secrets
import time
from collections import Counter
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path

from failure_lab.domain import Batch, Delivery
from failure_lab.fixtures import load_fixture_batches
from failure_lab.generator import generate_batches
from failure_lab.ingestion import create_bronze, land_delivery, load_bronze
from failure_lab.oracle import derive_ground_truth
from failure_lab.paths import DEFAULT_ARTIFACTS_DIR
from failure_lab.scenarios import SCENARIOS, STRATEGIES, default_replay_batch, plan_deliveries
from failure_lab.transform import run_dbt
from failure_lab.validation import RELATIONS, State, compare_states, read_state

RESULT_SCHEMA_VERSION = 1
MAX_RECORDED_DIVERGENCES = 50


@dataclass(frozen=True)
class ExperimentConfig:
    scenario: str
    strategy: str
    source: str = "generated"  # or "fixture"
    seed: int | None = 42
    orders: int | None = 20
    batches: int | None = 5
    replay_batch: int | None = None

    def __post_init__(self) -> None:
        if self.scenario not in SCENARIOS:
            raise ValueError(f"unknown scenario: {self.scenario}")
        if self.strategy not in STRATEGIES:
            raise ValueError(f"unknown strategy: {self.strategy}")
        if self.source not in ("generated", "fixture"):
            raise ValueError(f"unknown source: {self.source}")
        if self.replay_batch is not None and self.scenario != "duplicate-batch":
            raise ValueError("replay_batch only applies to the duplicate-batch scenario")


def run_experiment(config: ExperimentConfig, artifacts_dir: Path = DEFAULT_ARTIFACTS_DIR) -> dict:
    """Run one experiment and return its record, which is also saved as ``result.json``."""
    batches, resolved = _resolve_input(config)
    scenario = SCENARIOS[config.scenario]
    deliveries = plan_deliveries(scenario, batches, resolved["replay_batch"])
    expected = derive_ground_truth(batches)

    started_at = datetime.now(UTC)
    run_id = (
        f"{started_at:%Y%m%dT%H%M%SZ}-{config.scenario}-{config.strategy}-{secrets.token_hex(3)}"
    )
    run_dir = artifacts_dir / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=False)  # never reuse another run's directory

    record = {
        "result_schema_version": RESULT_SCHEMA_VERSION,
        "run_id": run_id,
        "experiment_id": _experiment_id(resolved, deliveries),
        "scenario": config.scenario,
        "incident": scenario.incident,
        "strategy": config.strategy,
        "seed": resolved["seed"],
        "config": resolved,
        "environment": {
            "python": platform.python_version(),
            **{name: version(name) for name in ("duckdb", "dbt-core", "dbt-duckdb")},
        },
        "started_at": started_at.isoformat(),
        "deliveries": [],
        "execution_status": "failed",
        "integrity_status": "not_evaluated",
        "expected_integrity_status": scenario.expected_integrity[config.strategy],
        "error": None,
        "duration_seconds": None,
        "expected": _summarize(expected),
        "observed": None,
        "divergence_counts": {},
        "divergences": [],
    }
    _write_json(run_dir / "expected_state.json", _labelled(expected))

    clock = time.perf_counter()
    try:
        run_pipeline(run_dir, config.strategy, deliveries, record["deliveries"])
        record["duration_seconds"] = round(time.perf_counter() - clock, 3)
        observed = read_state(run_dir / "lab.duckdb", config.strategy)
        record["execution_status"] = "succeeded"
    except Exception as error:  # an operational failure is a result, not a crash of the lab
        record["duration_seconds"] = round(time.perf_counter() - clock, 3)
        record["error"] = f"{type(error).__name__}: {error}"
    else:
        divergences = compare_states(expected, observed)
        record["integrity_status"] = "violated" if divergences else "conformant"
        record["observed"] = _summarize(observed)
        record["divergence_counts"] = dict(
            sorted(Counter(f"{d.relation}.{d.kind}" for d in divergences).items())
        )
        record["divergences"] = [asdict(d) for d in divergences[:MAX_RECORDED_DIVERGENCES]]
        _write_json(run_dir / "observed_state.json", _labelled(observed))

    _write_json(run_dir / "result.json", record)
    return record


def _resolve_input(config: ExperimentConfig) -> tuple[list[Batch], dict]:
    """Load the batches and make every implicit choice explicit, so the record is complete."""
    resolved = asdict(config)
    if config.source == "fixture":
        batches = load_fixture_batches()
        resolved |= {"seed": None, "orders": None, "batches": len(batches)}
    else:
        batches = generate_batches(config.seed, config.orders, config.batches)
    if config.scenario == "duplicate-batch" and config.replay_batch is None:
        resolved["replay_batch"] = default_replay_batch(len(batches))
    return batches, resolved


def run_pipeline(
    run_dir: Path, strategy: str, deliveries: Sequence[Delivery], processed: list[dict]
) -> None:
    database = run_dir / "lab.duckdb"
    landing = run_dir / "landing"
    landing.mkdir()
    create_bronze(database)
    for delivery in deliveries:
        landed = land_delivery(delivery, landing)
        load_bronze(database, delivery, landed)
        run_dbt(database, strategy, delivery.delivery_seq, run_dir / "dbt")
        processed.append(
            {
                "delivery_seq": delivery.delivery_seq,
                "batch_id": delivery.batch.batch_id,
                "received_at": delivery.received_at,
                "injected_fault": delivery.injected_fault,
                "rows": landed.rows,
                "content_sha256": delivery.batch.content_sha256,
                "file": landed.path.name,
                "file_sha256": landed.sha256,
            }
        )


def _experiment_id(resolved: dict, deliveries: Sequence[Delivery]) -> str:
    """Same configuration and same inputs give the same id, across runs and machines."""
    identity = [resolved, [(d.delivery_seq, d.batch.content_sha256) for d in deliveries]]
    return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()[:12]


def _summarize(state: State) -> dict:
    revenue = RELATIONS["daily_revenue"].columns.index("revenue_cents")
    return {
        "rows": {name: len(rows) for name, rows in state.items()},
        "revenue_cents": sum(row[revenue] for row in state["daily_revenue"]),
    }


def _labelled(state: State) -> dict:
    return {
        name: [
            dict(zip(RELATIONS[name].columns, row, strict=True)) for row in sorted(rows, key=str)
        ]
        for name, rows in state.items()
    }


def _write_json(path: Path, content: dict) -> None:
    path.write_text(json.dumps(content, indent=2, default=str) + "\n")
