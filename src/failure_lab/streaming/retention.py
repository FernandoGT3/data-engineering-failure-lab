"""Frees the space of streaming evidence, without losing what a result needs to be understood.

Almost all of it is one DuckDB file per run. That file follows from the log of the capture, which is
kept, and its final state is also kept as text. So it can go, and nothing else ever does. Runs that
did not end as expected keep theirs, because somebody may still want to look inside.
"""

import json
from datetime import UTC, datetime
from pathlib import Path

SINK = "sink.duckdb"
MARKER = "pruned.json"
# What has to be there for the sink to be superfluous.
KEPT = ("result.json", "journal.jsonl")


def prunable(root: Path, keep: int) -> list[tuple[Path, int]]:
    """Runs whose sink could go, with its size in bytes. The newest ``keep`` captures are kept."""
    if keep < 0:
        raise ValueError("--keep cannot be negative")
    captures = sorted(path.parent for path in root.glob("*/capture.json")) if root.is_dir() else []
    return [
        (run, (run / SINK).stat().st_size)
        for capture in captures[: max(len(captures) - keep, 0)]
        if not capture.is_symlink() and (capture / "log.jsonl").is_file()
        for run in sorted((capture / "runs").glob("*"))
        if not run.is_symlink() and _superfluous(run)
    ]


def _superfluous(run: Path) -> bool:
    sink = run / SINK
    if sink.is_symlink() or not sink.is_file() or not all((run / name).is_file() for name in KEPT):
        return False
    hypothesis = json.loads((run / "result.json").read_text())["hypothesis"]
    # Older results do not have it. There, what was documented was that the hypothesis held.
    return hypothesis.get("as_documented", hypothesis["held"])


def prune(run: Path) -> None:
    marker = {"pruned_at": datetime.now(UTC).isoformat(), "removed": [SINK]}
    (run / MARKER).write_text(json.dumps(marker) + "\n")
    (run / SINK).unlink()
