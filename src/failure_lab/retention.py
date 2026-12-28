"""Frees disk space without losing what the history needs.

A run's bulk can be produced again from its configuration, which gives the same experiment id. Its
configuration, journal and result cannot, and are small. So only the bulk is ever removed, and only
from runs that succeeded: anything else may still be resumed or investigated.
"""

import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

from failure_lab.history import describe
from failure_lab.locking import RunLock

BULK = ("lab.duckdb", "expected_state.json", "observed_state.json", "landing", "dbt")
MARKER = "pruned.json"


def prunable(artifacts_dir: Path, keep: int) -> list[tuple[Path, int]]:
    """Runs whose bulk could go, with its size in bytes. The newest ``keep`` are left alone."""
    if keep < 0:
        raise ValueError("--keep cannot be negative")
    runs = artifacts_dir / "runs"
    directories = sorted(d for d in runs.iterdir() if d.is_dir()) if runs.is_dir() else []
    return [
        (run_dir, size)
        for run_dir in directories[: max(len(directories) - keep, 0)]
        if not run_dir.is_symlink()
        and describe(run_dir)["status"] == "succeeded"
        and (size := sum(_size(run_dir / name) for name in BULK))
    ]


def prune(run_dir: Path) -> None:
    with RunLock(run_dir):
        marker = {"pruned_at": datetime.now(UTC).isoformat(), "removed": list(BULK)}
        # First, so that a run with only part of its bulk is never taken for a whole one.
        (run_dir / MARKER).write_text(json.dumps(marker) + "\n")
        for name in BULK:
            path = run_dir / name
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path)
            else:
                path.unlink(missing_ok=True)


def _size(path: Path) -> int:
    if path.is_symlink():
        return 0
    files = path.rglob("*") if path.is_dir() else [path]
    return sum(f.stat().st_size for f in files if f.is_file() and not f.is_symlink())
