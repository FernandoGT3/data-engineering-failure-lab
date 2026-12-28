"""The pipeline under test: how each strategy processes a delivery, and how it resumes.

Running the pipeline again on the same directory *is* the recovery procedure. Each strategy decides
what is left to do from the state it committed earlier.
"""

from collections.abc import Callable, Sequence
from datetime import datetime
from functools import partial
from pathlib import Path

from failure_lab.contract import verify_delivery
from failure_lab.control import (
    create_control,
    delivery_status,
    known_arrivals,
    publication_blockers,
    publish,
    published_through,
    record_status,
)
from failure_lab.domain import Delivery
from failure_lab.expectations import ALERTS, assess, read_calendar
from failure_lab.ingestion import create_bronze, is_in_bronze, land_delivery, load_bronze
from failure_lab.interruption import Interruption
from failure_lab.transform import run_dbt

Reach = Callable[[str], None]


def consumer_schema(strategy: str) -> str:
    """Where a consumer reads. Only the resilient strategy separates it from the working tables."""
    return "published" if strategy == "resilient" else strategy.replace("-", "_")


def run_pipeline(
    run_dir: Path,
    strategy: str,
    deliveries: Sequence[Delivery],
    journal,  # anything with append(dict)
    interruption: Interruption | None = None,
) -> None:
    (run_dir / "landing").mkdir(exist_ok=True)
    create_bronze(run_dir / "lab.duckdb")
    if strategy == "resilient":
        create_control(run_dir / "lab.duckdb")
    process = _process_resiliently if strategy == "resilient" else _process_naively
    for delivery in deliveries:

        def reach(point: str, seq: int = delivery.delivery_seq) -> None:
            if interruption and (interruption.delivery_seq, interruption.point) == (seq, point):
                interruption.strike(journal)

        process(run_dir, strategy, delivery, journal, reach)


def check_expectations(run_dir: Path, now: datetime, journal) -> None:
    """Compare what arrived with what was announced. Works without any new delivery.

    Informative: it never blocks a publication. A refused batch can be replaced by its producer, but
    waiting for one that may never come would withhold everything else for good.
    """
    states = assess(read_calendar(run_dir), known_arrivals(run_dir / "lab.duckdb"), now)
    alerts = {batch: s["state"] for batch, s in states.items() if s["state"] in ALERTS}
    journal.append(
        {
            "step": "expectations-checked",
            "now": now.isoformat(),
            "batches": states,
            "alerts": alerts,
        }
    )


def _process_naively(
    run_dir: Path, strategy: str, delivery: Delivery, journal, reach: Reach
) -> None:
    """EXPERIMENTAL CONTROL. Treats "loaded into Bronze" as "done", a common way to resume.

    Consumers read the tables dbt writes to, so nothing marks the moment a state is complete.
    """
    database, seq = run_dir / "lab.duckdb", delivery.delivery_seq
    note = partial(_note, journal, seq)
    if is_in_bronze(database, seq):
        note("skipped", reason="already in Bronze")
        return
    landed = land_delivery(delivery, run_dir / "landing")
    note("received", **_describe(delivery, landed))
    load_bronze(database, delivery, landed, lambda: reach("before-bronze-commit"))
    note("bronze-loaded")
    reach("after-bronze")
    run_dbt(database, strategy, seq, run_dir / "dbt", lambda: reach("after-silver"))
    note("transformed")
    reach("before-publish")
    reach("after-publish")
    note("completed")


def _process_resiliently(
    run_dir: Path, strategy: str, delivery: Delivery, journal, reach: Reach
) -> None:
    """Every step checks its own committed result first, and repeating it is harmless."""
    database, seq = run_dir / "lab.duckdb", delivery.delivery_seq
    batch_id = delivery.batch.batch_id
    note = partial(_note, journal, seq)
    if seq <= published_through(database):
        note("skipped", reason="already published")
        return
    landed = land_delivery(delivery, run_dir / "landing")
    note("received", **_describe(delivery, landed))

    status = delivery_status(database, seq)
    if status is None:
        verdict = verify_delivery(landed.path.parent, batch_id)
        status = verdict.status
        record_status(database, seq, batch_id, status, verdict.reasons, delivery.received_at)
        note("verified", verdict=status, reasons=list(verdict.reasons))
    if status in ("rejected", "unverifiable"):
        # Kept in the landing zone as evidence. It never reaches Bronze.
        note("completed")
        return

    if not is_in_bronze(database, seq):
        load_bronze(database, delivery, landed, lambda: reach("before-bronze-commit"))
        note("bronze-loaded")
    reach("after-bronze")
    if status != "transformed":
        # Includes the dbt tests: a state that fails them is never marked as transformed.
        warnings = run_dbt(database, strategy, seq, run_dir / "dbt", lambda: reach("after-silver"))
        record_status(database, seq, batch_id, "transformed", received_at=delivery.received_at)
        note("transformed", dbt_warnings=warnings)
    if blockers := publication_blockers(database):
        note("withheld", blockers=blockers)
    else:
        note("published", generation=publish(database, lambda: reach("before-publish")))
    reach("after-publish")
    note("completed")


def _note(journal, delivery_seq: int, step: str, **details) -> None:
    journal.append({"step": step, "delivery_seq": delivery_seq, **details})


def _describe(delivery: Delivery, landed) -> dict:
    return {
        "batch_id": delivery.batch.batch_id,
        "received_at": delivery.received_at,
        "injected_fault": delivery.injected_fault,
        "rows": landed.rows,
        "content_sha256": delivery.batch.content_sha256,
        "file": f"{landed.path.parent.name}/{landed.path.name}",
        "file_sha256": landed.sha256,
    }
