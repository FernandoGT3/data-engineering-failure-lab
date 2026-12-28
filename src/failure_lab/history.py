"""Answers questions about past runs, from the evidence each of them left behind.

There is no index: a run's directory is the only record of it, and reading all of them is fast. This
never opens a run's database, because another process may be writing to it. Nor does anything get
decided from it: recovery relies on what the pipeline committed, not on what is shown here.
"""

import json
from pathlib import Path

from failure_lab.expectations import ALERTS
from failure_lab.journal import read_journal
from failure_lab.live import read_clock
from failure_lab.locking import is_locked
from failure_lab.scenarios import SCENARIOS

STATUSES = ("succeeded", "failed", "running", "waiting", "interrupted", "unreadable")


def load_history(artifacts_dir: Path) -> list[dict]:
    """Every run, oldest first."""
    runs = artifacts_dir / "runs"
    return [describe(d) for d in sorted(runs.iterdir()) if d.is_dir()] if runs.is_dir() else []


def find_run(artifacts_dir: Path, reference: str) -> Path:
    """A run by its id, or by any part of it that no other run has."""
    runs = artifacts_dir / "runs"
    names = sorted(d.name for d in runs.iterdir() if d.is_dir()) if runs.is_dir() else []
    matches = [reference] if reference in names else [n for n in names if reference in n]
    if len(matches) != 1:
        raise ValueError(f"{reference!r} matches {len(matches)} runs in {runs}")
    return runs / matches[0]


def describe(run_dir: Path) -> dict:
    """One run, whatever phase of the lab wrote it and whatever state it is in."""
    config = {}
    try:
        config = _read(run_dir / "config.json")
        result = _read(run_dir / "result.json")
        progress = _read(run_dir / "progress.json")
        journal = read_journal(run_dir / "journal.jsonl")
    except ValueError:
        return _summary(run_dir, "unreadable", config, {}, [], [])
    attempts = progress.get("attempts") or result.get("attempts", [])
    status = _status(run_dir, result, attempts)
    return _summary(run_dir, status, config, result, attempts, journal)


def _status(run_dir: Path, result: dict, attempts: list[dict]) -> str:
    if is_locked(run_dir):
        return "running"
    if not result or (attempts and attempts[-1].get("outcome") is None):
        # Nobody holds the lock, so whoever was working on it is gone.
        never_started = not attempts and (run_dir / "progress.json").exists()
        return "waiting" if never_started else "interrupted"
    if result["execution_status"] == "in_progress":
        return "waiting" if read_clock(run_dir) else "interrupted"
    return result["execution_status"]


def _summary(
    run_dir: Path,
    status: str,
    config: dict,
    result: dict,
    attempts: list[dict],
    journal: list[dict],
) -> dict:
    # A run can be over because its pipeline cannot go on, and its data is judged all the same.
    judged = status in ("succeeded", "failed")
    integrity = result.get("integrity_status", "not_evaluated") if judged else "not_evaluated"
    expected = (
        result.get("expected_execution_status", "succeeded"),
        result.get("expected_integrity_status"),
    )
    expectations = result.get("expectations") or {}
    batches = expectations.get("batches", {})
    verified = [e for e in journal if e["step"] == "verified"]
    metrics = result.get("metrics", {})
    scenario = result.get("scenario") or config.get("scenario")
    return {
        "run_id": run_dir.name,
        "experiment_id": result.get("experiment_id"),
        "started_at": result.get("started_at") or (journal[0]["at"] if journal else None),
        # Known from the start, so a run without a result is not taken for one without a fault.
        "incident": getattr(SCENARIOS.get(scenario), "incident", None),
        "scenario": scenario,
        "strategy": result.get("strategy") or config.get("strategy"),
        "status": status,
        "integrity": integrity,
        "hypothesis_held": (status, integrity) == expected
        if integrity != "not_evaluated" and expected[1]
        else None,
        "consumers_exposed": {"exposed": True, "contained": False}.get(result.get("containment")),
        "attempts": len(attempts),
        "outcomes": [a.get("outcome") for a in attempts],
        "recovery": result.get("recovery"),
        "recovery_seconds": metrics.get("recovery_seconds"),
        "duration_seconds": result.get("duration_seconds"),
        "deliveries_received": len({e["delivery_seq"] for e in journal if e["step"] == "received"}),
        "deliveries_refused": [
            {k: e.get(k) for k in ("delivery_seq", "verdict", "reasons")}
            for e in verified
            if e["verdict"] != "accepted"
        ],
        "absent_batches": {b: s["state"] for b, s in batches.items() if s["state"] in ALERTS},
        # What the pipeline said itself. None if this strategy or this version never looked.
        "conflicts": _last_conflicts(journal),
        "last_publication": _last_publication(result, journal),
        "deliveries_behind": [o["deliveries_behind"] for o in result.get("observations", [])],
        "divergences": sum(result.get("divergence_counts", {}).values()),
        "error": result.get("error"),
    }


def _last_conflicts(journal: list[dict]) -> dict | None:
    checks = [e for e in journal if e["step"] == "conflicts-checked"]
    if not checks:
        return None
    return {k: checks[-1][k] for k in ("events", "versions", "orders", "kinds", "deliveries")}


def _last_publication(result: dict, journal: list[dict]) -> dict | None:
    """The journal may lack the last one, if the process died right after committing it."""
    seen = [
        {"generation": e["generation"], "through_delivery_seq": e["delivery_seq"]}
        for e in journal
        if e["step"] == "published"
    ]
    observed = [o.get("layers", {}).get("publication") for o in result.get("observations", [])]
    return max([*seen, *filter(None, observed)], key=lambda p: p["generation"], default=None)


def _read(path: Path) -> dict:
    return json.loads(path.read_text()) if path.exists() else {}
