"""Turns the evidence of streaming runs into what the Explorer shows. It judges nothing again.

It reads files only, so a report can be made where neither the services nor their clients are
installed. The sinks are not opened.
"""

import hashlib
import json
from collections import Counter
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path

from failure_lab.journal import read_journal
from failure_lab.streaming.explained import GUIDE, INCIDENTS
from failure_lab.streaming.scenarios import CASES, MAIN, SCENARIOS, STRATEGIES, Options

DIVERGENCES_SHOWN = 20


def collect(root: Path, matrix_only: bool = False) -> tuple[dict, dict[str, dict]]:
    """An overview, and the details of each run by its id. Of repeated runs, the last counts.

    ``matrix_only`` leaves out what somebody ran with other data or settings.
    """
    latest: dict[tuple, tuple[Path, dict]] = {}
    left_out = Counter()
    for run_dir in sorted(root.glob("*/runs/*/")) if root.is_dir() else []:
        path = run_dir / "result.json"
        if not path.exists():
            left_out["without_result"] += 1
            continue
        try:
            result = json.loads(path.read_text())
            known = (result["case"], result["strategy"]) in _CELLS and "each" in result["views"]
        except (ValueError, KeyError, TypeError):
            known = False
        if not known:
            left_out["unreadable"] += 1  # damaged, or from another version of the lab
        elif not (matrix_only and result["options"] != MATRIX):
            options = json.dumps(result["options"], sort_keys=True)
            latest[(result["case"], result["strategy"], options)] = (run_dir, result)
    rows, details = [], {}
    for run_dir, result in sorted(latest.values(), key=lambda found: _position(found[1])):
        capture = json.loads((run_dir.parents[1] / "capture.json").read_text())
        row = _row(run_dir, result, capture)
        rows.append(row)
        details[row["id"]] = _detail(run_dir, result, capture)
    overview = {
        "guide": GUIDE,
        "incidents": [
            {
                "id": identifier,
                **incident,
                "command": "uv run --extra streaming failure-lab streaming compare "
                + next(
                    s for s, cases in SCENARIOS.items() if CASES[cases[0]].incident == identifier
                ),
            }
            for identifier, incident in INCIDENTS.items()
        ],
        "strategies": {name: s.description for name, s in STRATEGIES.items()},
        "main_strategies": MAIN,
        "cases": {
            name: {
                "incident": case.incident,
                "description": case.description,
                "strategies": case.strategies,
            }
            for name, case in CASES.items()
        },
        "versions": next((d["capture"]["versions"] for d in details.values()), None),
        "origin": _origin([d["capture"] for d in details.values()]),
        # Nothing of these is shown, so at least it has to be said that they exist.
        "left_out": {} if matrix_only else dict(left_out),
        "runs": rows,
    }
    return overview, details


def undocumented(overview: dict) -> list[str]:
    """What keeps the matrix from being published: runs that are missing, or ended differently."""
    runs = {(r["case"], r["strategy"]): r for r in overview["runs"] if r["options"] == MATRIX}
    return [
        f"{case}, {strategy}: {'not run' if (case, strategy) not in runs else 'not as documented'}"
        for case, strategy in sorted(_CELLS)
        if (case, strategy) not in runs
        or not runs[case, strategy]["hypothesis"].get("as_documented", False)
    ]


def _origin(captures: list[dict]) -> dict | None:
    """When the logs were recorded, and by which code. More than one entry is worth knowing."""
    if not captures:
        return None
    code = {json.dumps(c["code"], sort_keys=True): c["code"] for c in captures}
    moments = sorted(c["captured_at"] for c in captures)
    return {"first": moments[0], "last": moments[-1], "code": list(code.values())}


MATRIX = asdict(Options())
_CELLS = {(name, strategy) for name, case in CASES.items() for strategy in case.strategies}
_CASE_ORDER, _STRATEGY_ORDER = list(CASES), list(STRATEGIES)


def _position(result: dict) -> tuple:
    options = result["options"]
    return (
        _CASE_ORDER.index(result["case"]),
        json.dumps([options[name] or 0 for name in sorted(options)]),
        _STRATEGY_ORDER.index(result["strategy"]),
    )


def _row(run_dir: Path, result: dict, capture: dict) -> dict:
    final = result["reconciliation"]["end"]
    views = result["views"]
    return {
        "id": f"{capture['captured_at']}-{run_dir.name}-{capture['name'].removeprefix('lab_')}",
        "case": result["case"],
        "strategy": result["strategy"],
        "options": result["options"],
        "outcome": result["outcome"],
        "integrity": result["integrity_status"],
        "reported_success": result["reported_success"],
        "lag": result["attempts"][-1]["lag"],
        "hypothesis": result["hypothesis"],
        "views": {name: count for name, count in views.items() if name != "each"},
        "noticed": {
            "consumer": not result["reported_success"],
            "checks": list(result["failed_checks"]),
            "reconciliation": [method for method, n in final.items() if n],
        },
    }


def _detail(run_dir: Path, result: dict, capture: dict) -> dict:
    divergences = result["divergences"]
    found = json.loads((run_dir.parents[1] / "identities.json").read_text())
    target = {(topic, partition): end for topic, partition, end in capture["target"]}
    return {
        "capture": {
            name: capture[name]
            for name in ("kind", "transactions", "changes", "records", "fence", "versions")
        }
        | {
            "captured_at": _moment(capture["captured_at"]),
            "code": capture.get("code"),  # unknown for logs from before version 0.2.0
        },
        "attempts": [
            {name: attempt[name] for name in ("attempt", "exit_code", "seconds", "lag", "progress")}
            | {"partitions": _partitions(attempt["attempt"], run_dir, target)}
            for attempt in result["attempts"]
        ],
        "groups": _groups(run_dir, result, target),
        "records": {**result["records"], "copies": found["repeated_records"]},
        "revenue_cents": result["revenue_cents"],
        "held_back": result["held_back"],
        "unproven": result["unproven"],
        "failed_checks": result["failed_checks"],
        "reconciliation": result["reconciliation"],
        "divergence_counts": [
            {"relation": relation, "kind": kind, "count": count}
            for (relation, kind), count in Counter(
                (d["relation"], d["kind"]) for d in divergences
            ).items()
        ],
        "divergences": divergences[:DIVERGENCES_SHOWN],
        "evidence": [
            {
                "path": f"{run_dir.parents[1].name}/{path.relative_to(run_dir.parents[1])}",
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
            for path in (
                run_dir.parents[1] / "log.jsonl",
                run_dir / "journal.jsonl",
                run_dir / "result.json",
            )
        ],
    }


def _moment(stamp: str) -> str:
    return datetime.strptime(stamp, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC).isoformat()


def _short(topic: str) -> str:
    return topic.rpartition(".")[2]


def _partitions(attempt: int, run_dir: Path, target: dict) -> list[dict]:
    """How far each partition was read, written and confirmed in one attempt."""
    lines = [x for x in read_journal(run_dir / "journal.jsonl") if x["attempt"] == attempt]
    start = next((x["start"] for x in lines if x["step"] == "started"), [])
    reached = {}
    for step in ("received", "persisted", "acknowledged"):
        done = {x["group"] for x in lines if x["step"] == step}
        # "received" says where a group ends, so that is also what was written or confirmed.
        ends = [x["next"] for x in lines if x["step"] == "received" and x["group"] in done]
        reached[step] = {(t, p): offset for t, p, offset in (ends[-1] if ends else start)}
    return [
        {
            "topic": _short(topic),
            "partition": partition,
            "from": offset,
            "read": reached["received"][topic, partition],
            "written": reached["persisted"][topic, partition],
            "confirmed": reached["acknowledged"][topic, partition],
            "end": target[topic, partition],
        }
        for topic, partition, offset in sorted(start)
    ]


def _groups(run_dir: Path, result: dict, target: dict) -> list[dict]:
    """What happened to each group of records, in the order of the journal."""
    views = {(v["attempt"], v["group"]): v["found"] for v in result["views"]["each"]}
    groups: dict[tuple, dict] = {}
    for line in read_journal(run_dir / "journal.jsonl"):
        key = (line["attempt"], line.get("group"))
        step = line["step"]
        if step == "received":
            groups[key] = {
                "attempt": key[0],
                "group": key[1],
                "at": line["at"],
                "records": len(line["offsets"]),
                "partitions": sorted({f"{_short(t)} {p}" for t, p, _ in line["offsets"]}),
                "lag": sum(target[t, p] - offset for t, p, offset in line["next"]),
                "steps": [],
            }
        elif step == "finished":
            groups[key] = {
                "attempt": key[0],
                "group": None,
                "at": line["at"],
                "lag": line["lag"],
                "steps": ["finished"],
                "found": views.get(key),
            }
        if key[1] is None:
            continue
        groups[key]["steps"].append(step)
        if step == "applied":
            groups[key]["outcomes"] = line["outcomes"]
        elif step == "persisted":
            groups[key] |= {"found": views.get(key), "held": line["held"] or None}
            if line["published"] is not None:
                groups[key]["published"] = len(line["published"])
    return list(groups.values())
