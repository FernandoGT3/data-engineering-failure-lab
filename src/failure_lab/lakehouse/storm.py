"""Many writers at once, and nobody decides who is first. An exploration beside the main matrix.

The cases of F16 stop a writer at a known point, so they show one race each time, always the same.
Here the operating system decides. The number of conflicts is different in every run, and so only
what must be true in all of them is judged. Written down before the first run:

1. No operation that a writer reported as done is missing, and none is there twice. With both
   catalogs, and with both strategies, because all writers only add orders of their own.
2. An operation that was rejected is not there.
3. ``operation-id`` leaves the conflicts to PyIceberg, which gives up after 4 repetitions. With many
   writers, some operations will be rejected. ``conditional`` goes on, so none of its will be.
4. SQLite locks the whole catalog for each commit. That makes it slower, not wrong.
"""

import json
import secrets
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from failure_lab.journal import read_journal
from failure_lab.lakehouse import catalogs
from failure_lab.lakehouse.experiment import Run, _conflicts
from failure_lab.lakehouse.scenarios import PLANNED, Options
from failure_lab.lakehouse.workload import Action, Operation
from failure_lab.lakehouse.writer import EXIT_REJECTED

STORM_STRATEGIES = ("operation-id", "conditional")


def storm(strategy: str, kind: str, writers: int, operations: int, root: Path) -> dict:
    catalogs.ensure(kind)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    run = Run(
        "healthy", strategy, Options(), kind, root / f"{stamp}-storm-{kind}-{secrets.token_hex(4)}"
    )
    work = {
        f"writer-{w}": [
            Operation(f"op-{w}-{n}", (Action("place", f"ord-{w}-{n}", 100, "2026-01-05"),))
            for n in range(operations)
        ]
        for w in range(writers)
    }
    # Starting a process takes longer than a commit. So all of them wait, and begin together.
    processes = [
        run.start(name, todo, {"operation": todo[0].id, "point": PLANNED, "how": "freeze"})
        for name, todo in work.items()
    ]
    for process in processes:
        process.wait_until_frozen()
    for process in processes:
        process.go_on()
    codes = Counter(run.finish(process) for process in processes)

    lines = read_journal(run.journal)
    done = {x["operation"] for x in lines if x["step"] == "done"}
    rejected = {x["operation"] for x in lines if x["step"] == "rejected"}
    final = run.inspect()
    there = Counter(row[0].replace("ord-", "op-") for row in final.state(final.current)["orders"])
    commits = [x["at"] for x in lines if x["step"] == "confirmed"]
    seconds = (
        datetime.fromisoformat(max(commits)) - datetime.fromisoformat(min(commits))
    ).total_seconds()
    result = {
        "strategy": strategy,
        "catalog": kind,
        "writers": writers,
        "operations": writers * operations,
        "exit_codes": {str(code): n for code, n in codes.items()},
        "failed": sum(n for code, n in codes.items() if code not in (0, EXIT_REJECTED)),
        "done": len(done),
        "rejected": len(rejected),
        "lost": sorted(done - there.keys()),
        "twice": sorted(i for i, n in there.items() if n > 1),
        "there_but_rejected": sorted(rejected & there.keys()),
        "there_but_not_reported": sorted(there.keys() - done - rejected),
        "conflicts": _conflicts(lines),
        "commits": len(commits),
        "seconds": round(seconds, 2),
        "unreferenced": {k: len(v["unreferenced"]) for k, v in final.storage().items()},
        "problems": run.problems,
    }
    run.catalog.engine.dispose()
    (run.directory / "result.json").write_text(json.dumps(result, indent=1) + "\n")
    return result
