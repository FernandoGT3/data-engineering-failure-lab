"""Metrics and traces, derived from the evidence of finished and unfinished runs.

They are computed afterwards instead of being emitted while the pipeline runs, for one reason: an
attempt that dies from SIGKILL cannot close its spans or flush its counters, and those are the
attempts that matter here. The journal, written before each fault, survives them.

Both formats are read by standard tools, but nothing is sent anywhere.
"""

import hashlib
import json
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from datetime import datetime
from pathlib import Path

from failure_lab.journal import read_journal

# What the pipeline had just finished doing when it wrote each entry.
STEPS = {
    "received": "receive",
    "verified": "verify",
    "bronze-loaded": "ingest",
    "transformed": "transform",
    "published": "publish",
    "withheld": "withhold",
    "state-rejected": "reject-state",
    "expectations-checked": "check-expectations",
    "conflicts-checked": "check-conflicts",
}
_TRACED_FIELDS = (
    "run_id",
    "experiment_id",
    "scenario",
    "strategy",
    "integrity_status",
    "containment",
    "recovery",
)
_ERROR, _INTERNAL = 2, 1  # OTLP enumerations: STATUS_CODE_ERROR, SPAN_KIND_INTERNAL


def timed_steps(journal: Sequence[dict]) -> Iterator[tuple[dict, datetime, datetime]]:
    """Each step with its start, which is when the same attempt wrote its previous entry."""
    previous: dict[int, datetime] = {}
    for entry in journal:
        end = datetime.fromisoformat(entry["at"])
        start = previous.get(entry["attempt"])
        if start and entry["step"] in STEPS:
            yield entry, start, end
        previous[entry["attempt"]] = end


def prometheus(runs: Iterable[dict], runs_dir: Path) -> str:
    """The whole history in the Prometheus text format. Gauges, because runs can be pruned."""
    values: dict[str, Counter] = {name: Counter() for name in _HELP}

    def add(name: str, amount: float = 1, **labels: str) -> None:
        values[name][tuple(labels.items())] += amount

    for run in runs:
        if run["status"] == "unreadable":
            add("runs", scenario="", strategy="", status="unreadable")
            continue
        of = {"scenario": run["scenario"], "strategy": run["strategy"]}
        add("runs", **of, status=run["status"])
        add("deliveries_received", run["deliveries_received"], **of)
        add("divergences", run["divergences"], **of)
        for refused in run["deliveries_refused"]:
            add("deliveries_refused", **of, verdict=refused["verdict"])
        for state in run["absent_batches"].values():
            add("batches_absent", **of, state=state)
        for unit in ("events", "versions", "orders") if run["conflicts"] else ():
            add("conflicts_open", run["conflicts"][unit], **of, unit=unit)
        for outcome in run["outcomes"]:
            add("attempts", **of, outcome=outcome or "unfinished")
        if run["integrity"] != "not_evaluated":
            add("final_states", **of, integrity=run["integrity"])
        if run["consumers_exposed"] is not None:
            add("runs_exposing_inconsistent_data", int(run["consumers_exposed"]), **of)
        if run["recovery"] in ("succeeded", "failed"):
            add("recoveries", **of, result=run["recovery"])
        behind = tuple(of.items())
        staleness = values["deliveries_behind_max"]
        staleness[behind] = max(staleness[behind], *(b or 0 for b in run["deliveries_behind"]), 0)
        journal = read_journal(runs_dir / run["run_id"] / "journal.jsonl")
        add("publications", sum(e["step"] == "published" for e in journal), **of)
        for entry, start, end in timed_steps(journal):
            step = {"strategy": run["strategy"], "step": STEPS[entry["step"]]}
            add("step_seconds_sum", (end - start).total_seconds(), **step)
            add("step_seconds_count", **step)

    lines = []
    for name, series in values.items():
        lines += [f"# HELP failure_lab_{name} {_HELP[name]}", f"# TYPE failure_lab_{name} gauge"]
        for labels, value in sorted(series.items()):
            text = ",".join(f'{k}="{v}"' for k, v in labels)
            lines.append(f"failure_lab_{name}{{{text}}} {round(value, 6)}")
    return "\n".join(lines) + "\n"


_HELP = {
    "runs": "Runs by operational status.",
    "final_states": "Finished runs by whether their final state matches the ground truth.",
    "runs_exposing_inconsistent_data": "Runs whose consumers could see a state that never existed.",
    "attempts": "Attempts by how they ended.",
    "recoveries": "Runs that needed more than one attempt, by result.",
    "deliveries_received": "Deliveries that reached the landing zone.",
    "deliveries_refused": "Deliveries that broke their contract, by verdict.",
    "batches_absent": "Announced batches that were late or missing at the last check.",
    "conflicts_open": "Events in quarantine because they contradict each other, at the last check.",
    "publications": "Publications recorded by the pipeline.",
    "divergences": "Rows that differ from the ground truth in final states.",
    "deliveries_behind_max": "Most deliveries that a consistent visible state was behind.",
    "step_seconds_sum": "Time spent in each pipeline step.",
    "step_seconds_count": "Times each pipeline step finished.",
}


def trace(run_dir: Path) -> dict:
    """One run as an OpenTelemetry trace, in the OTLP JSON encoding.

    Identifiers follow from the run id, so every process and every retry lands in the same trace.
    """
    journal = read_journal(run_dir / "journal.jsonl")
    record = json.loads((run_dir / "result.json").read_text())
    root = _span_id(run_dir.name)
    spans = []
    for attempt in record["attempts"]:
        spans += _attempt_spans(run_dir.name, root, attempt, journal)
    failed = record["execution_status"] == "failed"
    spans.insert(
        0,
        {
            **_span(run_dir.name, root, None, f"experiment {record['scenario']}"),
            "startTimeUnixNano": _nanos(record["started_at"]),
            "endTimeUnixNano": max(
                (s["endTimeUnixNano"] for s in spans), key=int, default=_nanos(record["started_at"])
            ),
            "attributes": _attributes(
                {f"failure_lab.{name}": record[name] for name in _TRACED_FIELDS}
            ),
            # Wrong data is a finding of the experiment, not a failure of its execution.
            "status": {"code": _ERROR, "message": record["error"]} if failed else {},
        },
    )
    resource = {"attributes": _attributes({"service.name": "failure-lab"})}
    scope = {"scope": {"name": "failure_lab"}, "spans": spans}
    return {"resourceSpans": [{"resource": resource, "scopeSpans": [scope]}]}


def _attempt_spans(run_id: str, root: str, attempt: dict, journal: list[dict]) -> list[dict]:
    number = attempt["attempt"]
    entries = [e for e in journal if e["attempt"] == number and e["step"] != "attempt-ended"]
    if not entries:
        return []
    span_id = _span_id(run_id, number)
    outcome = attempt.get("outcome")
    context = {f"dagster.{k.removeprefix('dagster_')}": v for k, v in attempt["context"].items()}
    spans = [
        {
            **_span(run_id, span_id, root, f"attempt {number}: {attempt['label']}"),
            "startTimeUnixNano": _nanos(entries[0]["at"]),
            "endTimeUnixNano": _nanos(entries[-1]["at"]),  # its last sign of life
            "attributes": _attributes(
                {"failure_lab.outcome": outcome, "failure_lab.is_recovery": number > 1, **context}
            ),
            "status": {} if outcome == "completed" else {"code": _ERROR, "message": str(outcome)},
            "events": [
                {
                    "name": "fault-injected",
                    "timeUnixNano": _nanos(e["at"]),
                    "attributes": _attributes({k: e[k] for k in ("point", "mode", "delivery_seq")}),
                }
                for e in entries
                if e["step"] == "fault-injected"
            ],
        }
    ]
    for position, (entry, start, end) in enumerate(timed_steps(entries)):
        details = {
            f"failure_lab.{k}": entry[k]
            for k in (
                "delivery_seq",
                "batch_id",
                "verdict",
                "generation",
                "events",
                "versions",
                "orders",
            )
            if k in entry
        }
        spans.append(
            {
                **_span(run_id, _span_id(run_id, number, position), span_id, STEPS[entry["step"]]),
                "startTimeUnixNano": _nanos(start.isoformat()),
                "endTimeUnixNano": _nanos(end.isoformat()),
                "attributes": _attributes(details),
            }
        )
    return spans


def _span(run_id: str, span_id: str, parent: str | None, name: str) -> dict:
    trace_id = hashlib.sha256(run_id.encode()).hexdigest()[:32]
    parent_id = {"parentSpanId": parent} if parent else {}
    return {"traceId": trace_id, "spanId": span_id, **parent_id, "name": name, "kind": _INTERNAL}


def _span_id(*parts) -> str:
    return hashlib.sha256("/".join(["span", *map(str, parts)]).encode()).hexdigest()[:16]


def _attributes(values: dict) -> list[dict]:
    def typed(value) -> dict:
        if isinstance(value, bool):
            return {"boolValue": value}
        if isinstance(value, int):
            return {"intValue": str(value)}
        return {"stringValue": str(value)}

    return [{"key": k, "value": typed(v)} for k, v in values.items() if v is not None]


def _nanos(timestamp: str) -> str:
    moment = datetime.fromisoformat(timestamp)
    return str(int(moment.timestamp()) * 10**9 + moment.microsecond * 1000)
