"""Numbers measured from the database, the journal and the attempts. Nothing here is estimated."""

from datetime import datetime
from pathlib import Path

from failure_lab.database import connect


def has_layers(database: Path, strategy: str) -> bool:
    """Whether an attempt got far enough to create the tables that ``layer_state`` reads."""
    needed = {("bronze", "deliveries")}
    if strategy == "resilient":
        needed |= {("control", "deliveries"), ("control", "publications")}
    with connect(database) as connection:
        tables = connection.execute(
            "select table_schema, table_name from information_schema.tables"
        )
        return needed <= set(tables.fetchall())


def layer_state(database: Path, strategy: str) -> dict:
    """How far each layer had got, to answer "what was materialized, and what was published?"."""
    with connect(database) as connection:
        layers = {"bronze": _sequence(connection, "select delivery_seq from bronze.deliveries")}
        if strategy == "resilient":
            layers["transformed"] = _sequence(
                connection,
                "select delivery_seq from control.deliveries where status = 'transformed'",
            )
            layers["publication"] = _latest_publication(connection)
    return layers


def measure(database: Path, strategy: str, journal: list[dict], attempts: list[dict]) -> dict:
    with connect(database) as connection:
        rows, distinct = connection.execute(
            "select count(*), count(distinct event_id) from bronze.order_events"
        ).fetchone()
        publications = (
            connection.execute("select count(*) from control.publications").fetchone()[0]
            if strategy == "resilient"
            else None
        )
    metrics = {
        "event_rows_in_bronze": rows,
        "repeated_event_rows_in_bronze": rows - distinct,
        "deliveries_received": len({e["delivery_seq"] for e in journal if e["step"] == "received"}),
        "publications": publications,
        "attempts": len(attempts),
        "recovery_attempts": len(attempts) - 1,
        "total_seconds": round(sum(a["duration_seconds"] for a in attempts), 3),
    }
    refused = [e for e in journal if e["step"] == "verified" and e["verdict"] != "accepted"]
    metrics["deliveries_refused"] = len(refused)
    metrics["publications_withheld"] = sum(e["step"] == "withheld" for e in journal)
    # Noticed by the contract, by the gate before publishing, or by the pipeline not surviving it.
    noticed = refused or [e for e in journal if e["step"] == "state-rejected"]
    disputed = [e for e in journal if e["step"] == "conflicts-checked" and e["events"]]
    if noticed:
        seq, noticed_at = noticed[0]["delivery_seq"], noticed[0]["at"]
        metrics["detection_seconds"] = _seconds(_arrival(journal, seq), noticed_at)
    elif disputed:
        # From the arrival of the delivery that contradicted an earlier one.
        seq = max(disputed[0]["deliveries"])
        metrics["detection_seconds"] = _seconds(_arrival(journal, seq), disputed[0]["at"])
    elif stopped := next(
        (a for a in attempts if a["outcome"] == "failed" and a["as_planned"]), None
    ):
        seq = stopped["last_step"]["delivery_seq"]
        metrics["detection_seconds"] = _seconds(_arrival(journal, seq), stopped["ended_at"])
    recovery = next(
        (a for a in attempts if a["recovers"] and a["as_planned"] and a["outcome"] == "completed"),
        None,
    )
    if recovery:
        metrics["recovery_seconds"] = recovery["duration_seconds"]
    fault = next((e for e in journal if e["step"] == "fault-injected"), None)
    if fault:
        # From just before the fault until the lab saw that the process had ended.
        metrics["detection_seconds"] = _seconds(fault["at"], attempts[0]["ended_at"])
    return metrics


def detection(journal: list[dict], attempts: list[dict], observations: list[dict]) -> dict:
    """Who would have noticed something, as opposed to what the ground truth says.

    ``pipeline`` lists the signals the pipeline itself raised. The dbt tests of the controls are run
    by the lab after each attempt; ``None`` means that the pipeline runs them itself, as a gate.
    """
    signals = {f"process {a['outcome']}" for a in attempts if a["outcome"] in ("killed", "raised")}
    gated = {e["attempt"] for e in journal if e["step"] == "state-rejected"}
    for attempt in attempts:
        if attempt["outcome"] == "failed" and attempt["attempt"] not in gated:
            error = attempt.get("error", "an error")
            signals.add(f"pipeline stopped by {error.partition(':')[0]}")
    for entry in journal:
        if entry["step"] == "verified" and entry["verdict"] != "accepted":
            signals.add(f"delivery {entry['verdict']}")
        signals |= {f"delivery {state}" for state in entry.get("alerts", {}).values()}
        signals |= {f"state rejected by {test}" for test in entry.get("failed_tests", [])}
        signals |= {f"events in {kind} conflict" for kind in entry.get("kinds", {})}
        for name in entry.get("dbt_warnings") or []:
            signals.add(f"warning from {name.removeprefix('resilient_').split('_resilient')[0]}")
    labels = {a["attempt"]: a["label"] for a in attempts}
    disputed = [e for e in journal if e["step"] == "conflicts-checked" and e["events"]]
    probed = any(o["dbt_tests"] is not None for o in observations)
    unit_tests = [t for o in observations for t in o.get("dbt_unit_tests", [])]
    return {
        "pipeline": sorted(signals),
        "conventional_dbt_tests": _first_failures(observations, "conventional") if probed else None,
        "domain_dbt_tests": _first_failures(observations, "domain") if probed else None,
        # The moment matters here too. A conflict only shows once both versions have arrived.
        **({"conflicts_noticed": labels[disputed[0]["attempt"]]} if disputed else {}),
        **({"dbt_unit_tests": _unit_test_verdict(unit_tests)} if unit_tests else {}),
    }


def _unit_test_verdict(tests: list[dict]) -> str:
    failed = sorted({t["test"] for t in tests if t["status"] != "pass"})
    return f"failed: {', '.join(failed)}" if failed else "passed"


def _arrival(journal: list[dict], delivery_seq: int) -> str:
    return next(
        e["at"] for e in journal if e["step"] == "received" and e["delivery_seq"] == delivery_seq
    )


def _first_failures(observations: list[dict], kind: str) -> dict[str, list[str]]:
    """Tests that did not pass, under the observation at which each first did so.

    The moment matters: a test that fails only after a resend did not detect the damaged delivery.
    """
    seen, failures = set(), {}
    for observation in observations:
        new = {
            t["test"]
            for t in observation["dbt_tests"] or []
            if t["kind"] == kind and t["status"] != "pass"
        } - seen
        if new:
            failures[observation["label"]] = sorted(new)
            seen |= new
    return failures


def _sequence(connection, query: str) -> list[int]:
    return sorted(row[0] for row in connection.execute(query).fetchall())


def _latest_publication(connection) -> dict | None:
    row = connection.execute(
        "select generation, through_delivery_seq from control.publications "
        "order by generation desc limit 1"
    ).fetchone()
    return dict(zip(("generation", "through_delivery_seq"), row, strict=True)) if row else None


def _seconds(start: str, end: str) -> float:
    return round((datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds(), 3)
