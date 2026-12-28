"""The pipeline under test: how each strategy processes a delivery, and how it resumes.

Running the pipeline again on the same directory *is* the recovery procedure. Each strategy decides
what is left to do from the state it committed earlier.
"""

from collections.abc import Callable, Sequence
from functools import partial
from pathlib import Path

from failure_lab.control import (
    create_control,
    delivery_status,
    publish,
    published_through,
    record_status,
)
from failure_lab.domain import Delivery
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
    note = partial(_note, journal, seq)
    if seq <= published_through(database):
        note("skipped", reason="already published")
        return
    landed = land_delivery(delivery, run_dir / "landing")
    note("received", **_describe(delivery, landed))

    if delivery_status(database, seq) is None:
        record_status(database, seq, delivery.batch.batch_id, "accepted")
    if not is_in_bronze(database, seq):
        load_bronze(database, delivery, landed, lambda: reach("before-bronze-commit"))
        note("bronze-loaded")
    reach("after-bronze")
    if delivery_status(database, seq) != "transformed":
        # Includes the dbt tests: a state that fails them is never marked as transformed.
        run_dbt(database, strategy, seq, run_dir / "dbt", lambda: reach("after-silver"))
        record_status(database, seq, delivery.batch.batch_id, "transformed")
        note("transformed")
    generation = publish(database, lambda: reach("before-publish"))
    note("published", generation=generation)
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
        "file": landed.path.name,
        "file_sha256": landed.sha256,
    }
