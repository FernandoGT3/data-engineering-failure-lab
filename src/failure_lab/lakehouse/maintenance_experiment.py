"""What the maintenance says about itself, and whether the table and the storage agree with it."""

import hashlib
import json
from pathlib import Path

from pyiceberg.table import TableProperties

from failure_lab.journal import read_journal
from failure_lab.lakehouse import catalogs
from failure_lab.lakehouse.catalogs import IDENTIFIER
from failure_lab.lakehouse.cleaning import MAINTAINED, WINDOW
from failure_lab.lakehouse.cleaning_experiment import Reader
from failure_lab.lakehouse.connection import LosesTheReply
from failure_lab.lakehouse.history_experiment import verdict
from failure_lab.lakehouse.maintenance import (
    EXIT_DEFERRED,
    EXIT_UNKNOWN,
    NAME,
    last_word,
    make_disposable,
)
from failure_lab.lakehouse.reference import expected_state
from failure_lab.lakehouse.registry import Registry
from failure_lab.lakehouse.scenarios import METADATA, SWAPPING, VARIANTS, Options
from failure_lab.lakehouse.stage import KILLED, Stage
from failure_lab.lakehouse.tables import digest
from failure_lab.lakehouse.workload import one_after_the_other
from failure_lab.lakehouse.writer import table_properties

# What has to be true for each word: has the catalog another version, and may files be gone?
MOVED = {"planned": False, "nothing": False, "untouched": False, "expired": True}
KEEPS_ALL = {"planned", "nothing", "untouched", "expired", "unknown"}
EXITS = {"untouched": EXIT_DEFERRED, "expired": EXIT_DEFERRED, "unknown": EXIT_UNKNOWN}


def maintained(name: str, strategy: str, options: Options, kind: str, root: Path) -> list[dict]:
    properties = table_properties(VARIANTS["lineage"])
    if name == "commits-are-repeated":
        properties = {TableProperties.COMMIT_NUM_RETRIES: "4"}
    writes = "operation-id" if name == "commits-are-repeated" else "carried"
    stage = Stage(f"{name}--{strategy}", writes, kind, root, properties)
    warehouse = catalogs.warehouse(stage.directory)
    make_disposable(warehouse, stage.name)
    registry = Registry(stage.catalog)
    registry.create()
    operations = one_after_the_other(options.seed, options.orders)
    truth = digest(expected_state(operations))
    # A writer dies when its files are ready, so that there is something that nobody needs.
    strike = {"operation": operations[5].id, "point": METADATA, "how": "kill"}
    died = stage.finish(stage.start("writer", operations, strike))
    stage.check("the writer was not killed", died == KILLED)
    stage.check("the writer failed", stage.finish(stage.start("writer", operations)) == 0)

    def clean(port: int | None = None, **more):
        config = {"strategy": strategy, "window": WINDOW, "expire": True}
        return stage.launch("maintenance", "cleaner", config | more, port)

    reader = None
    if name == "reader-there":
        reader = Reader(stage, stage.catalog.load_table(IDENTIFIER).metadata.current_snapshot_id)
    if name == "twice":
        stage.check("the first time failed", stage.finish(clean()) == 0)

    before = _everything(stage)
    if name == "reply-lost":
        proxy = LosesTheReply(catalogs.PORT)
        cleaner = clean(proxy.port, strike={"operation": NAME, "point": SWAPPING, "how": "freeze"})
        cleaner.wait_until_frozen()
        proxy.arm()
        cleaner.go_on()
        code = stage.finish(cleaner)
        proxy.close()
        stage.check("the catalog had not committed", proxy.confirmed)
    else:
        code = stage.finish(clean(dry_run=name == "dry-run"))
    after = _everything(stage)
    attempt = stage.attempts[-1]["attempt"]
    said = last_word(read_journal(stage.journal), "cleaner", attempt)
    problems = _untrue(said, code, before, after)

    follow_up = None
    if name in ("dry-run", "reply-lost"):
        follow_up = _afterwards(stage, clean, name, attempt)
    if reader:
        rows = reader.read()
        problems += [] if rows is not None else ["the reader lost its files"]
    last = stage.look("end")
    problems += [] if last["state"] == truth else ["the table is not what it was"]
    if damage := stage.inspect().damage():
        problems.append(f"files are missing: {damage}")
    return [
        verdict(
            stage,
            MAINTAINED[name],
            "MAINTAINED",
            name,
            strategy,
            outcome="wrong" if problems else said["state"],
            said=said,
            untrue=problems,
            exit_code=code,
            deleted={"files": len(before["files"].keys() - after["files"].keys())},
            table_moved=before["version"] != after["version"],
            follow_up=follow_up,
            looks=stage.looks,
        )
        | {"evidence": stage}
    ]


def _afterwards(stage: Stage, clean, name: str, attempt: int) -> dict:
    """After a plan: does a run do what it said? After a lost reply: does the next run cope?"""
    plan = stage.directory / f"cleaner-{attempt}-inventory.json"
    before = _everything(stage)
    more = {"plan": str(plan)} if name == "dry-run" else {}
    stage.check("the next run failed", stage.finish(clean(**more)) == 0)
    gone = sorted(before["files"].keys() - _everything(stage)["files"].keys())
    stage.check("the next run had nothing to do", bool(gone))
    if name == "dry-run":
        files = json.loads(plan.read_text())["files"]
        announced = sorted(entry["file"] for entry in files if entry["decision"] == "delete")
        stage.check("the run did something else than the plan", gone == announced)
    return {"deleted": len(gone)}


def _everything(stage: Stage) -> dict:
    """The version that the catalog points to, and each file of the table with its content."""
    location = Path(stage.inspect().location.removeprefix("file://"))
    root = location.parent.parent
    files = {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in root.rglob("*")
        if path.is_file()
    }
    return {"version": location.name, "files": files}


def _untrue(said: dict, code: int, before: dict, after: dict) -> list[str]:
    """What the maintenance has said, against what can be seen from outside."""
    state, found = said["state"], []
    moved = before["version"] != after["version"]
    gone = before["files"].keys() - after["files"].keys()
    if MOVED.get(state, moved) != moved:
        found.append(f"{state}, and the table {'has' if moved else 'has not'} moved")
    if state in KEEPS_ALL and gone:
        found.append(f"{state}, and {len(gone)} files are gone")
    if not moved and after["files"] != before["files"] and state != "finished":
        found.append(f"{state}, and the storage is not what it was")
    kept = before["files"].keys() & after["files"].keys()
    if any(after["files"][file] != before["files"][file] for file in kept):
        found.append("a file has another content")
    if said["deleted"] is not None and said["deleted"] != len(gone):
        found.append(f"it speaks of {said['deleted']} files, and {len(gone)} are gone")
    if code != EXITS.get(state, 0):
        found.append(f"{state}, with exit code {code}")
    return found
