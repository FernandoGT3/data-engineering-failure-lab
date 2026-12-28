"""Numbers measured from the database, the journal and the attempts. Nothing here is estimated."""

from datetime import datetime
from pathlib import Path

from failure_lab.database import connect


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
    if refused:
        arrival = next(
            e
            for e in journal
            if e["step"] == "received" and e["delivery_seq"] == refused[0]["delivery_seq"]
        )
        metrics["detection_seconds"] = _seconds(arrival["at"], refused[0]["at"])
    if len(attempts) > 1:
        metrics["recovery_seconds"] = attempts[1]["duration_seconds"]
    fault = next((e for e in journal if e["step"] == "fault-injected"), None)
    if fault:
        # From just before the fault until the lab saw that the process had ended.
        metrics["detection_seconds"] = _seconds(fault["at"], attempts[0]["ended_at"])
    return metrics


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
