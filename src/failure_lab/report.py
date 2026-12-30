"""Turns past runs into the static files that the Failure Lab Explorer shows.

This is the only place where evidence is translated for the Explorer. It classifies what the runs
recorded, and judges nothing again: verdicts come from ``result.json``, steps from the journal, and
what is unknown stays unknown. The pages only draw what they find here.

The databases are never opened. Another process may be writing to them, and everything that is shown
was already saved as JSON.
"""

import hashlib
import json
import re
import shutil
import tempfile
from collections import Counter
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path

from failure_lab.catalog import INCIDENTS, STRATEGIES, describe_case
from failure_lab.conflicts import describe_conflicts
from failure_lab.evaluation import judge, moments
from failure_lab.expectations import CALENDAR_NAME
from failure_lab.experiment import SCENARIO_OPTIONS, resolve
from failure_lab.faults import ARRIVALS, DAMAGES, DRIFTS
from failure_lab.history import describe, find_run
from failure_lab.interruption import FAIL_MODES, FAIL_POINTS
from failure_lab.journal import read_journal
from failure_lab.paths import REPO_ROOT
from failure_lab.provenance import provenance
from failure_lab.publication import seal
from failure_lab.regression import UPDATE_KEYS
from failure_lab.retention import MARKER as PRUNED
from failure_lab.scenarios import SCENARIOS
from failure_lab.telemetry import timed_steps
from failure_lab.validation import RELATIONS

REPORT_SCHEMA_VERSION = 3
SITE = Path(__file__).parent / "explorer"
DATASET = ("source", "seed", "orders", "batches")
# Options with a fixed set of values are listed in the order in which the lab defines them.
_VALUES = {
    "source": ("generated", "fixture"),
    "damage": DAMAGES,
    "arrival": ARRIVALS,
    "fail_point": FAIL_POINTS,
    "fail_mode": FAIL_MODES,
    "drift": tuple(DRIFTS),
    "update_key": tuple(UPDATE_KEYS),
}
_DEFAULTS = {"source": "generated", "seed": 42, "orders": 20, "batches": 5}

# How the pipeline itself may notice something, by how it words the signal in ``detection``.
SIGNALS = (
    ("contract", ("delivery rejected", "delivery unverifiable")),
    ("calendar", ("delivery late", "delivery missing")),
    ("gate", ("state rejected by",)),
    ("process", ("process killed", "process raised", "pipeline stopped by")),
    ("conflict", ("events in",)),
    # Not an alert: these tests also fail for data that is merely late, so they stop nothing.
    ("warning", ("warning from",)),
)
# The directory that would name a user, on any of the usual systems.
_LOCAL_PATH = re.compile(
    r"/(?:home|Users)/[^/\s\"'\\]+|[A-Za-z]:(?:\\\\)+Users(?:\\\\)+[^\\\s\"']+"
)
ALERTS = ("contract", "calendar", "gate", "process", "conflict")
STEP_CLASSES = {
    "received": "receive",
    "verified": "verify",
    "bronze-loaded": "ingest",
    "transformed": "transform",
    "published": "publish",
    "withheld": "withhold",
    "state-rejected": "reject",
    "expectations-checked": "check",
    "conflicts-checked": "review",
    "fault-injected": "fault",
    "skipped": "skip",
}


def build_report(
    artifacts_dir: Path,
    output: Path,
    run_ids: Sequence[str] | None = None,
    selection: str | None = None,
    streaming_dir: Path | None = None,
    matrix_only: bool = False,
    lakehouse_dir: Path | None = None,
) -> tuple[Path, dict[str, dict]]:
    """Write a complete, self-contained site. Returns its first page, and what it has of each lab.

    ``streaming_dir`` and ``lakehouse_dir`` are the evidence of the other labs. Without it, the site
    says that it is not there, and how to get it. No lab needs another one to be there.
    ``matrix_only`` limits it to the documented experiments.
    """
    runs_dir = artifacts_dir / "runs"
    if run_ids:
        directories = sorted({find_run(artifacts_dir, reference) for reference in run_ids})
    else:
        directories = (
            sorted(d for d in runs_dir.iterdir() if d.is_dir()) if runs_dir.is_dir() else []
        )
    _prepare(output)
    evaluations = _evaluations(artifacts_dir)
    rows = []
    for directory in directories:
        row, detail = _read_run(directory)
        row["evaluation"] = evaluations.get(row["run_id"])
        rows.append(row)
        _write(output / "data" / "runs", row["run_id"], detail, "FAILURE_LAB_RUN")
    rows.sort(key=position)
    others = {}
    for name, evidence in (("streaming", streaming_dir), ("lakehouse", lakehouse_dir)):
        others[name], details = _other(name, evidence, matrix_only)
        for identifier, detail in details.items():
            _write(output / "data" / "runs", identifier, detail, "FAILURE_LAB_RUN")
        _write(output / "data", name, others[name], f"FAILURE_LAB_{name.upper()}")
    report = {
        "report_schema_version": REPORT_SCHEMA_VERSION,
        "generated_at": datetime.now(UTC).isoformat(),
        "provenance": provenance(),
        "selection": selection or ("selected runs" if run_ids else "every run in the history"),
        "incidents": _incidents(),
        "strategies": STRATEGIES,
        # Which strategies each scenario is meant for. Without it, a run that is not there could
        # be missing, or could make no sense.
        "scenarios": {s.name: s.compared for s in SCENARIOS.values()},
        "relations": {
            name: {"columns": relation.columns, "key": relation.key}
            for name, relation in RELATIONS.items()
        },
        "laboratories": laboratories(rows, others),
        "groups": groups(rows),
        "runs": rows,
    }
    _write(output / "data", "report", report, "FAILURE_LAB_REPORT")
    seal(output)
    return output / "index.html", report["laboratories"]


def laboratories(rows: list[dict], others: dict[str, dict | None]) -> dict[str, dict]:
    """What there is of each laboratory. The command and all pages use this, and no count of theirs.

    A run ``with_result`` may be right or wrong, or say that it is incomplete. That is for the lab
    to tell. One ``without_result`` is still running, waits, was interrupted, or failed before it
    could be judged. The laboratories ask different questions, so these numbers are not added up.
    """
    unreadable = sum(r["status"] == "unreadable" for r in rows)
    judged = sum(r["integrity"] != "not_evaluated" for r in rows)
    found = {
        "batch": {
            "included": True,
            "with_result": judged,
            "without_result": len(rows) - judged - unreadable,
            "unreadable": unreadable,
        }
    }
    for name, overview in others.items():
        shown = overview or {"runs": [], "left_out": {}}
        found[name] = {
            "included": overview is not None,
            "with_result": len(shown["runs"]),
            "without_result": shown["left_out"].get("without_result", 0),
            "unreadable": shown["left_out"].get("unreadable", 0),
        }
        if "races" in shown:  # they measure, and have no result that could be right or wrong
            found[name]["races"] = len((shown["races"] or {}).get("races", []))
    return found


def _other(lab: str, evidence: Path | None, matrix_only: bool) -> tuple[dict | None, dict]:
    """What another lab has to show. Neither its packages nor its services are needed for that."""
    if evidence is None:
        return None, {}
    module = import_module(f"failure_lab.{lab}.evidence")  # not needed by anybody else in batch
    return module.collect(evidence, matrix_only)


def position(row: dict) -> tuple:
    """Where a run belongs in the report: by incident, variant, data and strategy.

    Run ids begin with a time and end at random, and experiments run in parallel. Sorted by id, the
    same cases would change places each time that they are run. The id only decides between
    repetitions of one case, which are therefore shown from the oldest to the newest.
    """
    options, dataset = row["options"], row["dataset"]
    return (
        _rank(row["incident"], (*INCIDENTS, None)),
        _rank(row["scenario"], tuple(SCENARIOS)),
        *(_rank(options.get(name), _VALUES.get(name, ())) for name in SCENARIO_OPTIONS),
        *(_rank(dataset.get(name), _VALUES.get(name, ())) for name in DATASET),
        row["comparison_id"] or "",
        _rank(row["strategy"], tuple(STRATEGIES)),
        row["run_id"],
    )


def _rank(value: object, known: tuple) -> tuple[int, float, str]:
    """Known values in their own order, then nothing, then numbers by size, then all the rest."""
    if value in known:
        return 0, known.index(value), ""
    if value is None:
        return 1, 0, ""
    if isinstance(value, int | float):
        return 2, value, ""
    return 3, 0, str(value)


def groups(rows: list[dict]) -> list[dict]:
    """The populations that the overview counts, each with its own denominator.

    The matrix runs every variant once, with the same data. Anything else was run for a reason of
    its own, so adding both up would give percentages that mean nothing.
    """
    matrix = [r for r in rows if r["evaluation"]]
    other = [r for r in rows if not r["evaluation"]]
    main, filters = (matrix, {"set": "matrix"}) if matrix else (other, {})
    found = [
        {"id": s, "filters": filters | {"strategy": s}, "totals": totals(of)}
        for s in STRATEGIES
        if (of := [r for r in main if r["strategy"] == s])
    ]
    found.append({"id": "matrix" if matrix else "all", "filters": filters, "totals": totals(main)})
    if matrix and other:
        found.append(
            {"id": "additional", "filters": {"set": "additional"}, "totals": totals(other)}
        )
    return found


def _evaluations(artifacts_dir: Path) -> dict[str, str]:
    """Which runs belong to a matrix, according to the evaluations that made them."""
    found = {}
    for file in sorted((artifacts_dir / "evaluations").glob("*/evaluation.json")):
        try:
            found |= {row["run_id"]: file.parent.name for row in _json(file)}
        except (ValueError, KeyError, TypeError):
            continue  # its runs are still reported, but as runs of their own
    return found


def totals(rows: Iterable[dict]) -> dict:
    """What is counted for each population.

    These are different questions. A confirmed hypothesis may well have predicted wrong data. Runs
    without a verdict are counted, and never as a success.
    """
    rows = list(rows)
    judged = [r for r in rows if r["integrity"] != "not_evaluated"]
    return {
        "runs": len(rows),
        "experiments": len({r["experiment_id"] for r in rows if r["experiment_id"]}),
        "evaluations": len({r["evaluation"] for r in rows if r["evaluation"]}),
        "judged": len(judged),
        "status": dict(Counter(r["status"] for r in rows)),
        "integrity": dict(Counter(r["integrity"] for r in rows)),
        "recovery": dict(Counter(r["recovery"] or "not_evaluated" for r in rows)),
        "exposed": sum(r["consumers_exposed"] is True for r in rows),
        "silent": sum(r["silent"] for r in judged),
        "alerted_late": sum(r["alerted_late"] for r in judged),
        "noticed": sum(bool(r["noticed_by"]) for r in judged),
        "with_absent_batches": sum(bool(r["absent_batches"]) for r in rows),
        "with_refused_deliveries": sum(bool(r["deliveries_refused"]) for r in rows),
        "held": sum(r["hypothesis_held"] is True for r in rows),
        "refuted": sum(r["hypothesis_held"] is False for r in rows),
    }


def _incidents() -> list[dict]:
    return [
        {
            "id": identifier,
            **incident,
            "scenarios": [
                {
                    "name": s.name,
                    "description": s.description,
                    "strategies": s.compared,
                    "command": f"uv run failure-lab compare {s.name}",
                }
                for s in SCENARIOS.values()
                if s.incident == identifier
            ],
        }
        for identifier, incident in INCIDENTS.items()
    ]


def _read_run(run_dir: Path) -> tuple[dict, dict]:
    summary = describe(run_dir)
    try:
        # Read again, because the run may have moved on. Each file is replaced atomically.
        record = _json(run_dir / "result.json")
        config = record.get("config") or _planned(run_dir)
        progress = _json(run_dir / "progress.json")
        journal = read_journal(run_dir / "journal.jsonl")
        return _row(summary, record, config, run_dir), _detail(
            summary, record, progress, journal, run_dir
        )
    except (ValueError, KeyError, TypeError) as error:
        # Damaged evidence is shown as damaged. It must not hide the other runs.
        row = summary | {"status": "unreadable", "integrity": "not_evaluated"}
        row |= {"hypothesis_held": None, "consumers_exposed": None}
        reason = f"{type(error).__name__}: {error}"
        return _row(row, {}, {}, run_dir), {"run_id": run_dir.name, "problem": reason}


def _planned(run_dir: Path) -> dict:
    """What a run without a result was going to do.

    Its own file only has what somebody asked for. Without the defaults it would look like a case
    that nobody ever finished, beside the finished runs of the very same case.
    """
    config, calendar = _json(run_dir / "config.json"), _json(run_dir / CALENDAR_NAME)
    known = config.get("scenario") in SCENARIOS and calendar
    return resolve(config, len(calendar)) if known else config


def _row(summary: dict, record: dict, config: dict, run_dir: Path) -> dict:
    options = {k: config[k] for k in SCENARIO_OPTIONS if config.get(k) is not None and k in config}
    dataset = {k: config.get(k) for k in DATASET}
    judged = summary["integrity"] != "not_evaluated"
    verdict = judge(record, options) if judged else {}
    signals = _signals(record) if judged else {}
    wrong = summary["consumers_exposed"] is True or summary["integrity"] == "violated"
    alerts = [signals[name] for name in ALERTS if judged and signals[name]["result"] == "noticed"]
    quiet = judged and wrong and summary["status"] == "succeeded"
    return {
        **summary,
        "created_at": _created_at(run_dir.name),
        "case": _case(summary["scenario"], options),
        "title": describe_case(summary["scenario"], options),
        "options": options,
        "dataset": dataset,
        "command": _command(summary["scenario"], dataset, options),
        # Runs with the same one differ in nothing but the strategy, so they can be compared.
        "comparison_id": _comparison_id(summary["scenario"], dataset, options) if config else None,
        "events": (record.get("expected") or {}).get("rows", {}).get("order_events"),
        "revenue": {
            side: (record.get(side) or {}).get("revenue_cents") for side in ("expected", "observed")
        },
        "consumers_saw": verdict.get("consumers saw"),
        "expected_integrity": record.get("expected_integrity_status"),
        "expected_status": record.get("expected_execution_status", "succeeded") if record else None,
        "detection": signals,
        "noticed_by": [name for name, found in signals.items() if found["result"] == "noticed"],
        # Finished without an alert, although the data was wrong at some moment.
        "silent": quiet and not alerts,
        # An alert did come, but only after the correction, when the wrong data had been read.
        "alerted_late": quiet and bool(alerts) and all(a.get("too_late") for a in alerts),
        "detection_seconds": (record.get("metrics") or {}).get("detection_seconds"),
        "views": [_view(o) for o in record.get("observations", [])],
        "dagster": any(a.get("context") for a in record.get("attempts", [])),
        "data": _availability(run_dir, record),
    }


def _command(scenario: str | None, dataset: dict, options: dict) -> str | None:
    """How to repeat the comparison that a run belongs to, on any machine."""
    if scenario not in SCENARIOS or not dataset.get("source"):
        return None
    flags = {k: v for k, v in dataset.items() if v is not None and v != _DEFAULTS.get(k)}
    if dataset["source"] == "fixture":
        flags = {"source": "fixture"}
    parts = [f"--{k.replace('_', '-')} {v}" for k, v in (options | flags).items()]
    return " ".join(["uv run failure-lab compare", scenario, *parts])


def _created_at(run_id: str) -> str | None:
    """From the name of the run, because one that waits or is damaged has no other date."""
    try:
        created = datetime.strptime(run_id.partition("-")[0], "%Y%m%dT%H%M%SZ")
    except ValueError:
        return None
    return created.replace(tzinfo=UTC).isoformat()


def _case(scenario: str | None, options: dict) -> str:
    return " ".join([scenario or "unknown", *(f"{k}={v}" for k, v in options.items())])


def _comparison_id(scenario: str | None, dataset: dict, options: dict) -> str:
    identity = json.dumps([scenario, dataset, options], sort_keys=True)
    return hashlib.sha256(identity.encode()).hexdigest()[:12]


def _signals(record: dict) -> dict:
    """Who noticed something, and when, in one vocabulary for every kind of check.

    ``result`` is ``noticed``, ``silent``, ``gate`` (the pipeline runs these tests itself, so what
    they find appears as a rejected state) or ``unknown`` (this run did not record it).
    """
    detection = record.get("detection")
    if detection is None:
        return {
            name: {"result": "unknown", "what": []}
            for name in ("conventional", "domain", "unit", *(name for name, _ in SIGNALS))
        }
    recovered = {
        o["label"]
        for o in record["observations"]
        for a in record["attempts"]
        if a["attempt"] == o["attempt"] and a.get("recovers")
    }
    found = {
        kind: _tests(detection.get(f"{kind}_dbt_tests"), recovered)
        for kind in ("conventional", "domain")
    }
    unit = detection.get("dbt_unit_tests")
    found["unit"] = {
        "result": "unknown" if unit is None else "silent" if unit == "passed" else "noticed",
        "what": [unit] if unit else [],
    }
    for name, prefixes in SIGNALS:
        what = [s for s in detection.get("pipeline", []) if s.startswith(prefixes)]
        found[name] = {"result": "noticed" if what else "silent", "what": what}
    if record.get("conflicts") is None:  # no quarantine, or a version of the lab without the alert
        found["conflict"] = {"result": "unknown", "what": []}
    elif found["conflict"]["what"]:
        found["conflict"]["too_late"] = detection.get("conflicts_noticed") in recovered
    return found


def _tests(failures: dict | None, recovered: set[str]) -> dict:
    if failures is None:
        return {"result": "gate", "what": []}
    failures = moments(failures)
    what = [f"{moment}: {test}" for moment, tests in failures.items() for test in tests]
    return {
        "result": "noticed" if what else "silent",
        "what": what,
        # A test that fails for the first time after the correction did not detect the incident.
        "too_late": bool(what) and set(failures) <= recovered,
    }


def _view(observation: dict) -> dict:
    """What consumers could see at one moment."""
    return {
        "label": observation["label"],
        "attempt": observation["attempt"],
        "consistent": observation["consistent"],
        "behind": observation["deliveries_behind"],
        "revenue_cents": observation["visible"]["revenue_cents"],
    }


def _availability(run_dir: Path, record: dict) -> str:
    if (run_dir / PRUNED).exists():
        return "removed"  # by the retention command, on purpose
    return "available" if (run_dir / "observed_state.json").exists() else "absent"


def _detail(
    summary: dict, record: dict, progress: dict, journal: list[dict], run_dir: Path
) -> dict:
    attempts = progress.get("attempts") or record.get("attempts", [])
    return {
        "run_id": summary["run_id"],
        "snapshot_of_unfinished_run": summary["integrity"] == "not_evaluated",
        "environment": record.get("environment") or progress.get("environment") or {},
        "expected": record.get("expected"),
        "observed": record.get("observed"),
        "deliveries": record.get("deliveries", []),
        "expectations": record.get("expectations") or {},
        "conflicts": record.get("conflicts"),
        "metrics": record.get("metrics") or {},
        "attempts": [_attempt(a, journal) for a in attempts],
        "observations": [
            {
                **_view(o),
                "rows": o["visible"]["rows"],
                "events_missing": o["events_missing"],
                "events_not_received": o.get("events_not_received"),
                "divergence_counts": o["divergence_counts"],
                "publication": o["layers"].get("publication"),
                "failed_tests": [
                    t["test"] for t in o.get("dbt_tests") or [] if t["status"] != "pass"
                ],
                "tests_run": len(o["dbt_tests"]) if o.get("dbt_tests") is not None else None,
            }
            for o in record.get("observations", [])
        ],
        "divergence_counts": record.get("divergence_counts", {}),
        "divergences": record.get("divergences", []),
        "daily_revenue": _daily_revenue(run_dir),
        "evidence": _evidence(run_dir),
    }


def _attempt(attempt: dict, journal: list[dict]) -> dict:
    """One attempt with its steps, and how well each moment is known."""
    number = attempt["attempt"]
    entries = [e for e in journal if e.get("attempt") == number]
    starts = {id(entry): start for entry, start, _ in timed_steps(entries)}
    ending = next((e for e in entries if e["step"] == "attempt-ended"), {})
    steps = [e for e in entries if e["step"] in STEP_CLASSES]
    outcome = attempt.get("outcome")
    if outcome is None:
        known = "unfinished"
    elif ending.get("noticed_afterwards"):
        known = "noticed_later"  # nobody was watching: it died at some moment before this one
    else:
        known = "seen_by_supervisor" if outcome == "killed" else "recorded"
    return {
        "attempt": number,
        "label": attempt.get("label"),
        "outcome": outcome,
        "as_planned": attempt.get("as_planned"),
        "recovers": attempt.get("recovers"),
        "error": (attempt.get("error") or "").splitlines()[:1],
        "started_at": attempt.get("started_at") or (entries[0]["at"] if entries else None),
        "last_sign_at": entries[-1]["at"] if entries and not ending else _last_sign(entries),
        "ended_at": attempt.get("ended_at"),
        "end_is": known,
        "context": attempt.get("context") or {},
        "steps": [
            {
                "class": _step_class(e),
                "step": e["step"],
                "delivery_seq": e.get("delivery_seq"),
                "at": e["at"],
                # Not recorded, but inferred: when the same attempt wrote its previous entry.
                "from": starts[id(e)].isoformat() if id(e) in starts else None,
                "detail": _step_detail(e),
            }
            for e in steps
        ],
    }


def _last_sign(entries: list[dict]) -> str | None:
    own = [e["at"] for e in entries if e["step"] != "attempt-ended"]
    return own[-1] if own else None


def _step_class(entry: dict) -> str:
    refused = entry["step"] == "verified" and entry["verdict"] != "accepted"
    absent = entry["step"] == "expectations-checked" and entry["alerts"]
    if entry["step"] == "conflicts-checked" and entry["events"]:
        return "conflict"
    return "refuse" if refused else "alert" if absent else STEP_CLASSES[entry["step"]]


def _step_detail(entry: dict) -> str:
    step = entry["step"]
    if step == "received":
        fault = f", {entry['injected_fault']} injected" if entry.get("injected_fault") else ""
        return f"{entry['batch_id']}, {entry['rows']} records{fault}"
    if step == "verified":
        return "; ".join([entry["verdict"], *entry["reasons"]])
    if step == "published":
        return f"generation {entry['generation']}"
    if step == "withheld":
        return "because of " + ", ".join(
            f"{b['batch_id']} ({b['status']})" for b in entry["blockers"]
        )
    if step == "state-rejected":
        return "failed: " + ", ".join(entry["failed_tests"])
    if step == "transformed":
        warned = [f"{len(entry['dbt_warnings'])} warning"] if entry.get("dbt_warnings") else []
        return ", ".join(
            [*(["orders rebuilt from history"] if entry.get("rebuilt") else []), *warned]
        )
    if step == "fault-injected":
        return f"{entry['mode']} at {entry['point']}"
    if step == "conflicts-checked":
        return describe_conflicts(entry) if entry["events"] else "no events contradict each other"
    if step == "expectations-checked":
        return ", ".join(f"{b} {s}" for b, s in entry["alerts"].items()) or "nothing is overdue"
    return entry.get("reason", "")


def _daily_revenue(run_dir: Path) -> list[dict] | None:
    """Per day, what consumers should see and what they do. ``None`` if the states are gone."""
    try:
        expected, observed = (
            {row["order_date"]: row for row in _json(run_dir / name)["daily_revenue"]}
            for name in ("expected_state.json", "observed_state.json")
        )
    except KeyError:
        return None
    return [
        {"day": day, "expected": expected.get(day), "observed": observed.get(day)}
        for day in sorted(expected.keys() | observed.keys())
    ]


def _evidence(run_dir: Path) -> list[dict]:
    """The files that this was read from, so that anybody can check it against them."""
    return [
        {
            "path": f"runs/{run_dir.name}/{name}",
            "sha256": hashlib.sha256((run_dir / name).read_bytes()).hexdigest(),
        }
        for name in ("config.json", "result.json", "journal.jsonl")
        if (run_dir / name).exists()
    ]


def _prepare(output: Path) -> None:
    """Start from a clean copy of the site, without ever clearing a directory of something else."""
    if output.exists() and any(output.iterdir()):
        if not _is_report(output / "data" / "report.json"):
            raise ValueError(f"{output} is not empty and does not contain a report")
        shutil.rmtree(output / "data")
    shutil.copytree(SITE, output, dirs_exist_ok=True)
    (output / "data" / "runs").mkdir(parents=True)


def _is_report(path: Path) -> bool:
    try:
        return "report_schema_version" in _json(path)
    except ValueError:
        return False


def _write(directory: Path, name: str, content: dict | None, variable: str) -> None:
    """The same content twice: as data, and as a script, which a page can load without a server."""
    text = json.dumps(content, default=str, separators=(",", ":"))
    # Error messages may contain paths, and a report is meant to be shared.
    for private in (str(REPO_ROOT), str(Path.home()), tempfile.gettempdir()):
        text = text.replace(private, "…")
    text = _LOCAL_PATH.sub("…", text)
    (directory / f"{name}.json").write_text(text + "\n")
    key = f"[{json.dumps(name)}]" if variable == "FAILURE_LAB_RUN" else ""
    start = f"(window.{variable} ??= {{}}){key}" if key else f"window.{variable}"
    (directory / f"{name}.js").write_text(f"{start} = {text};\n")


def _json(path: Path) -> dict:
    return json.loads(path.read_text()) if path.exists() else {}
