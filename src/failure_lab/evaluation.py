"""Runs every incident against every relevant strategy and judges them all by the same criteria."""

import json
import secrets
from collections.abc import Sequence
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, datetime
from multiprocessing import get_context
from pathlib import Path

from failure_lab.experiment import ExperimentConfig
from failure_lab.faults import ARRIVALS, DAMAGES, DRIFTS
from failure_lab.interruption import FAIL_POINTS
from failure_lab.regression import UPDATE_KEYS
from failure_lab.runner import run_experiment
from failure_lab.scenarios import SCENARIOS

COLUMNS = (
    "incident",
    "case",
    "strategy",
    "execution",
    "consumers saw",
    "recovery",
    "final state",
    "pipeline noticed",
    "conventional dbt tests",
    "domain dbt tests",
)


def cases(last_delivery: int) -> list[tuple[str, dict]]:
    """Every variant of every scenario, plus the two placements that change the outcome."""
    return [
        ("healthy", {}),
        ("duplicate-batch", {}),
        ("duplicate-batch", {"replay_batch": 1}),
        ("late-events", {}),
        *(("partial-delivery", {"damage": damage}) for damage in DAMAGES),
        *(("partial-write", {"fail_point": point}) for point in FAIL_POINTS),
        ("partial-write", {"fail_point": "after-silver", "fail_delivery": last_delivery}),
        ("partial-write", {"fail_point": "after-bronze", "fail_times": 3}),
        *(("missing-delivery", {"arrival": arrival}) for arrival in ARRIVALS),
        *(("schema-drift", {"drift": drift}) for drift in DRIFTS),
        *(("wrong-update-key", {"update_key": key}) for key in UPDATE_KEYS),
    ]


def evaluate(data: dict, artifacts_dir: Path, jobs: int) -> tuple[Path, list[dict]]:
    """Run the whole matrix. ``data`` holds the options that define the input dataset."""
    last_delivery = 3 if data.get("source") == "fixture" else data.get("batches", 5)
    planned = [
        (scenario, options, ExperimentConfig(scenario, strategy, **data, **options))
        for scenario, options in cases(last_delivery)
        for strategy in SCENARIOS[scenario].compared
    ]
    # Experiments must not share a process while running: dbt keeps process-wide state.
    with ProcessPoolExecutor(jobs, mp_context=get_context("spawn")) as pool:
        records = list(
            pool.map(run_experiment, [c for *_, c in planned], [artifacts_dir] * len(planned))
        )
    rows = [
        judge(record, options) for (_, options, _), record in zip(planned, records, strict=True)
    ]
    directory = (
        artifacts_dir / "evaluations" / f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{secrets.token_hex(3)}"
    )
    directory.mkdir(parents=True, exist_ok=False)
    (directory / "evaluation.json").write_text(json.dumps(rows, indent=2) + "\n")
    (directory / "evaluation.md").write_text(as_markdown(rows))
    return directory, rows


def as_markdown(rows: Sequence[dict]) -> str:
    lines = [
        "| " + " | ".join(COLUMNS) + " |",
        "|" + "---|" * len(COLUMNS),
        *("| " + " | ".join(str(row[c]) for c in COLUMNS) + " |" for row in rows),
    ]
    return "\n".join(lines) + "\n"


def judge(record: dict, options: dict) -> dict:
    """One row of the matrix, by the same criteria for every run.

    Old records lack fields that were added later. They say so instead of being given a value.
    """
    scenario, detection = record["scenario"], record.get("detection")
    if detection is None:
        tests = noticed = "not recorded"
    else:
        tests = None
        noticed = ", ".join(detection.get("pipeline", [])) or "nothing"
    ended_as_expected = record["execution_status"] == record.get(
        "expected_execution_status", "succeeded"
    )
    return {
        "incident": SCENARIOS[scenario].incident or "-",
        "case": " ".join([scenario, *(f"{k}={v}" for k, v in options.items())]),
        "strategy": record["strategy"],
        "consumers saw": _worst_view(record),
        "recovery": record.get("recovery", "not_evaluated").replace("_", " "),
        "final state": record["integrity_status"],
        "pipeline noticed": noticed,
        "conventional dbt tests": tests or _by_moment(detection.get("conventional_dbt_tests")),
        "domain dbt tests": tests or _by_moment(detection.get("domain_dbt_tests")),
        "unit tests": (detection or {}).get("dbt_unit_tests"),
        "execution": record["execution_status"],
        "unexpected_failure": record["execution_status"] == "failed" and not ended_as_expected,
        "hypothesis_held": ended_as_expected
        and record["integrity_status"] == record["expected_integrity_status"],
        "run_id": record["run_id"],
        "experiment_id": record["experiment_id"],
        "metrics": record.get("metrics", {}),
        "error": record["error"],
    }


def _worst_view(record: dict) -> str:
    """The least favourable state consumers were exposed to at any observation."""
    if record.get("containment") == "exposed":
        return "inconsistent state"
    if record.get("containment", "not_evaluated") == "not_evaluated":
        return "not evaluated"
    behind = max(o["deliveries_behind"] for o in record["observations"])
    return f"consistent, up to {behind} behind" if behind else "consistent, current"


def moments(failures: dict[str, list[str]] | list[str]) -> dict[str, list[str]]:
    """Failed tests by moment. The first records of phase 2 only have a list of them."""
    if isinstance(failures, dict):
        return failures
    return {"moment not recorded": failures} if failures else {}


def _by_moment(failures: dict[str, list[str]] | None) -> str:
    if failures is None:
        return "run as a gate"
    parts = [f"{moment}: {', '.join(tests)}" for moment, tests in moments(failures).items()]
    return "; ".join(parts) or "nothing"
