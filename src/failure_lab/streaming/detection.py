"""How much of what can go wrong would anybody notice?

**A simulation**, on a log that real services produced. Each change of it is left out once, and
written twice once, in a sink that does nothing against either. Then every check looks at the
result, and the reference of the lab says whether it was wrong at all.

The signatures of the source are not simulated. PostgreSQL computed them when the log was captured.
"""

import json
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from functools import cache, partial
from pathlib import Path

from failure_lab.paths import REPO_ROOT
from failure_lab.streaming.reconciliation import METHODS, differences, size
from failure_lab.streaming.records import Record
from failure_lab.streaming.reference import expected_state
from failure_lab.streaming.scenarios import STRATEGIES
from failure_lab.streaming.sink import Sink
from failure_lab.streaming.tables import KEYS, RELATIONS
from failure_lab.streaming.workload import plan_transactions
from failure_lab.validation import compare_states

LOG = REPO_ROOT / "fixtures" / "cdc" / "steady.jsonl"
SEED, ORDERS = 42, 20
FAULTS = {"lost": 0, "repeated": 2}  # how often the change is written


def read_records(path: Path) -> list[Record]:
    return [Record(**json.loads(line)) for line in path.read_text().splitlines()]


@cache
def _given() -> tuple[list[Record], dict, dict]:
    changes = [c for t in plan_transactions(SEED, ORDERS) for c in t.changes]
    records = [r for r in read_records(LOG) if r.table in KEYS and r.value is not None]
    point = json.loads(LOG.with_suffix(".point.json").read_text())
    return records, expected_state(changes), point["signatures"]


def _try(fault: str, victim: int) -> tuple[bool, set[str]]:
    """Whether the result is wrong, and who notices."""
    records, truth, source = _given()
    sink = Sink(Path(":memory:"), STRATEGIES["persist-first"])
    try:
        sink.begin()
        for n, record in enumerate(records):
            sink.write([record] * (FAULTS[fault] if n == victim else 1))
        sink.commit()
        wrong = bool(compare_states(truth, sink.state(), RELATIONS))
        noticed = {name for name, n in differences(source, sink.signatures()).items() if n}
        if any(sink.failed_checks().values()):
            noticed.add("checks of the sink")
    finally:
        sink.close()
    return wrong, noticed


def study(jobs: int = 4) -> dict:
    records, _, source = _given()
    observers = ("checks of the sink", *METHODS)
    result = {"changes": len(records), "bytes": {n: size(source[n]) for n in METHODS}}
    with ProcessPoolExecutor(jobs) as pool:
        for fault in FAULTS:
            tried = list(pool.map(partial(_try, fault), range(len(records)), chunksize=8))
            wrong = [noticed for is_wrong, noticed in tried if is_wrong]
            result[fault] = {
                "wrong": len(wrong),
                "noticed": {name: sum(name in noticed for noticed in wrong) for name in observers},
                # What this observer adds to the checks that need no source.
                "added": {
                    name: sum(name in n and observers[0] not in n for n in wrong)
                    for name in METHODS
                },
                "by nobody": sum(not noticed for noticed in wrong),
                "false alarms": dict(
                    Counter(name for is_wrong, noticed in tried if not is_wrong for name in noticed)
                ),
            }
    return result


def as_markdown(result: dict) -> str:
    lines = [
        f"Simulated on a real log: each of {result['changes']} changes lost once, "
        "and written twice once.\n",
        "| Noticed by | Bytes from the source | "
        + " | ".join(f"{result[f]['wrong']} wrong if {f}" for f in FAULTS)
        + " | Lost, and missed by the first line |",
        "|---|---:|---:|---:|---:|",
    ]
    for name in ("checks of the sink", *METHODS):
        cost = result["bytes"].get(name, 0)
        found = " | ".join(str(result[fault]["noticed"][name]) for fault in FAULTS)
        lines.append(f"| {name} | {cost:,} | {found} | {result['lost']['added'].get(name, '')} |")
    lost, repeated = (result[fault]["by nobody"] for fault in FAULTS)
    lines.append(f"| nobody | | {lost} | {repeated} | |")
    return "\n".join(lines) + "\n"
