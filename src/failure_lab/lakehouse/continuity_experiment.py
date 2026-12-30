"""Lets others work on a table that remembers, and sends everything again."""

from dataclasses import asdict
from pathlib import Path

from pyiceberg.table import Table
from pyiceberg.types import StringType

from failure_lab.journal import read_journal
from failure_lab.lakehouse import catalogs, recovery
from failure_lab.lakehouse.catalogs import IDENTIFIER, SCHEMA
from failure_lab.lakehouse.cleaning import WINDOW
from failure_lab.lakehouse.continuity import CONTINUED
from failure_lab.lakehouse.history_experiment import GOOD, TAKEN_BACK, current_after, verdict
from failure_lab.lakehouse.maintenance import make_disposable
from failure_lab.lakehouse.memory import AGAIN, LEDGER, declared
from failure_lab.lakehouse.reference import expected_state
from failure_lab.lakehouse.registry import Registry
from failure_lab.lakehouse.scenarios import VARIANTS, Options
from failure_lab.lakehouse.stage import Stage
from failure_lab.lakehouse.tables import RELATIONS, digest
from failure_lab.lakehouse.workload import Action, Operation, one_after_the_other
from failure_lab.lakehouse.writer import EXIT_UNDECIDED, table_properties
from failure_lab.validation import compare_states

# Comes with the second sending, so that it shows as well whether the producer can go on.
NEXT = Operation("op-0009", (Action("place", "ord-90001", 4_200, "2026-01-06", True),))


def continued(name: str, strategy: str, options: Options, kind: str, root: Path) -> list[dict]:
    late = name == "adopted-late"
    memory = VARIANTS[strategy].memory
    properties = table_properties(VARIANTS[strategy]) | ({} if late else declared(memory))
    stage = Stage(f"{name}--{strategy}", strategy, kind, root, properties)
    operations = one_after_the_other(options.seed, options.orders)
    first = stage.start("writer", operations, strategy="lineage" if late else None)
    stage.check("the writer failed", stage.finish(first) == 0)
    done = stage.look("done")
    stage.check("done, but wrong", done["state"] == digest(expected_state(operations)))

    table = lambda: stage.catalog.load_table(IDENTIFIER)  # noqa: E731
    wanted = done["state"]
    match name:
        case "respected":
            _administrate(stage)
            version = stage.look("administrated")["metadata"]
            _administrate(stage)
            again = stage.look("administrated again")["metadata"]
            stage.check("the second time changed something", version == again)
        case "ignored" | "ignored-and-expired":
            table().append(SCHEMA.as_arrow().empty_table(), snapshot_properties={"by": "somebody"})
            if name.endswith("expired"):
                recovery.plain_expiry(table(), recovery.all_but_current(table()))
        case "entries-removed":
            names = [key for key in table().properties if key.startswith(LEDGER)]
            stage.check("there are entries", bool(names) == (memory != "carried"))
            if names:
                with table().transaction() as transaction:
                    transaction.remove_properties(*names)
        case "adopted-late":
            recovery.plain_expiry(table(), recovery.all_but_current(table()))
        case "taken-back-and-expired":
            target = current_after(stage, operations[GOOD - 1].id)
            recovery.rollback(table(), target, dict.fromkeys(TAKEN_BACK, AGAIN))
            recovery.expiry(table(), recovery.all_but_current(table()))
            wanted = digest(expected_state(operations[:GOOD]))
    left = stage.look("somebody was here")
    stage.check("the rows are not what they should be", left["state"] == wanted)
    if name.endswith("expired"):
        stage.check("snapshots are left", len(table().snapshots()) == 1)

    code = stage.finish(stage.start("again", [*operations, NEXT]))
    end = stage.look("sent again")
    truth = expected_state([*operations, NEXT])
    final = stage.inspect()
    state = final.state(final.current)
    if code == EXIT_UNDECIDED:
        outcome = "undecided" if end["state"] == left["state"] else "wrong"
    else:
        stage.check(f"the writer ended with {code}", code == 0)
        outcome = "right" if digest(state) == digest(truth) else "wrong"
    lines = [entry for entry in read_journal(stage.journal) if entry["writer"] == "again"]
    return [
        verdict(
            stage,
            CONTINUED[name],
            "CONTINUED",
            name,
            strategy,
            outcome=outcome,
            said={e["operation"]: e["step"] for e in lines if e["step"] in ("done", "undecided")},
            reasons=[entry["reason"] for entry in lines if entry["step"] == "undecided"],
            divergences=[asdict(d) for d in compare_states(truth, state, RELATIONS)],
            rows={"expected": len(truth["orders"]), "observed": len(state["orders"])},
            looks=stage.looks,
            snapshots=final.snapshots(),
        )
        | {"evidence": stage}
    ]


def _administrate(stage: Stage) -> None:
    """What people do to a table who know that it remembers something."""
    warehouse = catalogs.warehouse(stage.directory)
    make_disposable(warehouse, stage.name)
    Registry(stage.catalog).create()
    config = {"strategy": "fenced", "window": WINDOW, "expire": True}
    code = stage.finish(stage.launch("maintenance", "cleaner", config))
    stage.check("the maintenance failed", code == 0)
    add_once(stage.catalog.load_table(IDENTIFIER))


def add_once(table: Table) -> None:
    """A column and partitions, unless they are there. PyIceberg refuses to add them twice."""
    if "channel" not in table.schema().column_names:
        with table.update_schema() as change:
            change.add_column("channel", StringType())
    if table.spec().is_unpartitioned():
        with table.update_spec() as change:
            change.add_identity("order_date")
