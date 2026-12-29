"""Limits, outages and locks: what a writer does when a commit does not simply succeed or fail.

The races at the end let the operating system decide who meets whom, as in ``storm.py``. Only what
must be true in every run is judged there. The rest are measurements of this machine.
"""

import json
import secrets
import statistics
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import text

from failure_lab.journal import read_journal
from failure_lab.lakehouse import catalogs
from failure_lab.lakehouse.connection import LosesTheReply
from failure_lab.lakehouse.contention import TROUBLES
from failure_lab.lakehouse.history_experiment import verdict
from failure_lab.lakehouse.precedence import out_of_time
from failure_lab.lakehouse.reference import expected_state
from failure_lab.lakehouse.scenarios import (
    METADATA,
    PLANNED,
    STRATEGIES,
    SWAPPING,
    VARIANTS,
    Options,
)
from failure_lab.lakehouse.stage import Stage, wait_until
from failure_lab.lakehouse.tables import digest
from failure_lab.lakehouse.workload import Action, Operation, one_after_the_other
from failure_lab.lakehouse.writer import EXIT_REJECTED, EXIT_UNDECIDED, table_properties

PATIENCE = 14.0  # seconds for an operation until its writer is called stuck. Longer than any limit
OUTAGE = 2.0
TROUBLED = 5  # operations are done before the one that meets the trouble


def troubled(name: str, strategy: str, options: Options, kind: str, root: Path) -> list[dict]:
    stage = Stage(
        f"{name}--{strategy}",
        strategy,
        kind,
        root,
        table_properties((STRATEGIES | VARIANTS)[strategy]),
    )
    operations = one_after_the_other(options.seed, options.orders)
    troubled_one = operations[TROUBLED].id

    def freeze(point: str) -> dict:
        return {"operation": troubled_one, "point": point, "how": "freeze"}

    proxy = LosesTheReply(catalogs.PORT)
    neighbour, lock = None, None

    def noted(*steps: str) -> bool:
        return any(
            (x["writer"], x["operation"]) == ("writer", troubled_one) and x["step"] in steps
            for x in read_journal(stage.journal)
        )

    if name in ("reply-lost", "reply-lost-for-long", "catalog-away"):
        writer = stage.start("writer", operations, freeze(METADATA), proxy.port)
        writer.wait_until_frozen()
        if name == "catalog-away":
            proxy.go_away()
        else:
            proxy.stays_away = name.endswith("long")
            proxy.arm()
        writer.go_on()
        began = time.monotonic()
        if name == "catalog-away":
            time.sleep(OUTAGE)
            proxy.come_back()
    else:
        stage.check("setup failed", stage.finish(stage.start("setup", operations[:TROUBLED])) == 0)
        if name == "hung-neighbour":
            neighbour = stage.start("neighbour", operations, freeze(SWAPPING))
            neighbour.wait_until_frozen()
        else:
            lock = stage.catalog.engine.connect()
            lock.execute(
                text("select 1 from iceberg_tables where catalog_name = :name for update"),
                {"name": stage.name},
            )
        writer = stage.start("writer", operations)
        # On a slow machine, the start of a process alone can take longer than any limit.
        wait_until("the writer is in trouble", lambda: noted("begins") or not writer.running)
        began = time.monotonic()

    def over() -> bool:
        return not writer.running or noted("done", "rejected", "undecided")

    while not over() and time.monotonic() < began + PATIENCE:
        time.sleep(0.02)
    seconds = round(time.monotonic() - began, 2)
    code = stage.finish(writer) if over() else None
    proxy.close()
    if name.startswith("reply-lost"):
        stage.check("the catalog had not committed", proxy.confirmed)
    when_it_ended = stage.look("the writer ended, or was given up")
    if lock is not None:
        lock.rollback()
        lock.close()
    if code is None:
        writer.kill()
        stage.finish(writer)
    codes = {"writer": code}
    if neighbour:
        neighbour.go_on()
        codes["neighbour"] = stage.finish(neighbour)
    end = stage.look("end")

    done = {n: digest(expected_state(operations[:n])) for n in (TROUBLED, TROUBLED + 1, 8)}
    outcome = {None: "stuck", 0: "right", EXIT_REJECTED: "rejected"}.get(code, "unknown")
    promised = {
        "stuck": list(done.values()),
        "right": [done[8]],
        "rejected": [done[TROUBLED]],
        "unknown": [done[TROUBLED], done[TROUBLED + 1]],
    }[outcome]
    if when_it_ended["state"] not in promised:
        outcome = "wrong"
    if codes.get("neighbour") == 0 and end["state"] != done[8]:
        outcome = "wrong"
    said = [
        {k: x[k] for k in ("step", "kind", "reason", "attempt") if k in x}
        for x in read_journal(stage.journal)
        if x["writer"] == "writer" and x["step"] in ("failed", "rejected", "undecided", "settled")
    ]
    return [
        verdict(
            stage,
            TROUBLES[name],
            "TROUBLES",
            name,
            strategy,
            outcome=outcome,
            exit_codes=codes,
            seconds_in_trouble=seconds,
            said=said,
            looks=stage.looks,
        )
        | {"evidence": stage}
    ]


# --- races ----------------------------------------------------------------------------------------

RACERS = ("operation-id", "conditional", "bounded")


def race(strategy: str, kind: str, writers: int, operations: int, root: Path) -> dict:
    catalogs.ensure(kind)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    title = f"{writers}-writers--{strategy}"
    stage = Stage(
        title,
        strategy,
        kind,
        root / f"{stamp}-race-{kind}-{secrets.token_hex(4)}",
        table_properties((STRATEGIES | VARIANTS)[strategy]),
    )
    stage.luck = stage.name  # other pauses in each race
    work = {
        f"writer-{w}": [
            Operation(f"op-{w}-{n}", (Action("place", f"ord-{w}-{n}", 100, "2026-01-05"),))
            for n in range(operations)
        ]
        for w in range(writers)
    }
    # Starting a process takes longer than a commit. So all of them wait, and begin together.
    processes = [
        stage.start(name, todo, {"operation": todo[0].id, "point": PLANNED, "how": "freeze"})
        for name, todo in work.items()
    ]
    for process in processes:
        process.wait_until_frozen()
    for process in processes:
        process.go_on()
    codes = Counter(stage.finish(process) for process in processes)
    result = _race_result(stage, codes, writers * operations)
    result |= {"strategy": strategy, "catalog": kind, "writers": writers}
    stage.catalog.engine.dispose()
    (stage.directory / "result.json").write_text(json.dumps(result, indent=1) + "\n")
    return result


def _race_result(stage: Stage, codes: Counter, planned: int) -> dict:
    lines = read_journal(stage.journal)
    of: dict[str, list[dict]] = defaultdict(list)
    for line in lines:
        if line["operation"]:
            of[line["operation"]].append(line)

    def having(step: str) -> set[str]:
        return {i for i, entries in of.items() if any(x["step"] == step for x in entries)}

    done, rejected = having("done"), having("rejected")
    unknown = having("undecided")
    final = stage.inspect()
    there = Counter(row[0].replace("ord-", "op-") for row in final.state(final.current)["orders"])
    order = [s["operation_id"] for s in final.snapshots() if s["operation_id"]]
    # From the first refusal of an operation to its end, for those that got there.
    recovery = [
        _at(next(x for x in entries if x["step"] == "done"))
        - _at(next(x for x in entries if x["step"] == "refused"))
        for i, entries in of.items()
        if i in done and any(x["step"] == "refused" for x in entries)
    ]
    storage = final.storage()
    written = sum(x["step"] == "creates" and x["kind"] == "data" for x in lines)
    kept = storage["data"]["current"] + storage["data"]["history"]
    ends = [_at(x) for x in lines if x["step"] in ("done", "rejected", "undecided")]
    begin = min(_at(x) for x in lines if x["step"] == "resumed")
    return {
        "planned": planned,
        "attempted": len(of),
        "done": len(done),
        "rejected": len(rejected),
        "unknown": len(unknown),
        "not_started": planned - len(of),
        "commits_tried": sum(x["step"] == "commit" for x in lines),
        "conflicts": sum(x["step"] == "refused" for x in lines),
        "seconds": round(max(ends) - begin, 3),
        "recovery_seconds": {
            "median": round(statistics.median(recovery), 3) if recovery else None,
            "longest": round(max(recovery), 3) if recovery else None,
        },
        "data_files_written": written,
        "data_files_abandoned": len(storage["data"]["unreferenced"]),
        "files_abandoned": sum(len(storage[k]["unreferenced"]) for k in storage),
        "written_for_each_kept": round(written / kept, 2) if kept else None,
        # What must be empty in every race.
        "lost": sorted(done - there.keys()),
        "twice": sorted(i for i, n in there.items() if n > 1),
        "there_but_rejected": sorted(rejected & there.keys()),
        "there_but_not_reported": sorted(there.keys() - done - rejected - unknown),
        "against_the_clock": out_of_time(lines, order),
        "failed_writers": sum(
            n for code, n in codes.items() if code not in (0, EXIT_REJECTED, EXIT_UNDECIDED)
        ),
        "exit_codes": {str(code): n for code, n in codes.items()},
    }


MUST_BE_EMPTY = ("lost", "twice", "there_but_rejected", "there_but_not_reported")
MUST_BE_EMPTY += ("against_the_clock", "failed_writers")


def check_guesses(results: list[dict]) -> dict[str, dict]:
    """GUESSES of ``contention.py``, against all races together. None if it was not tried."""
    of: dict[tuple[str, int], list[dict]] = defaultdict(list)
    for r in results:
        of[r["strategy"], r["writers"]].append(r)

    def middle(strategy: str, writers: int, key: str) -> float | None:
        values = [r[key] for r in of[strategy, writers] if r[key] is not None]
        return statistics.median(values) if values else None

    def total(strategy: str, writers: int, key: str) -> int | None:
        races = of[strategy, writers]
        return sum(r[key] for r in races) if races else None

    def guess(true, *found) -> dict:
        return {"held": None if None in found else bool(true(*found)), "found": list(found)}

    few, many = 2, 8
    amplification, abandoned = "written_for_each_kept", "data_files_abandoned"
    return {
        "nothing-lost": guess(
            lambda n: n == 0, sum(bool(r[key]) for r in results for key in MUST_BE_EMPTY)
        ),
        "conditional-grows": guess(
            lambda a, b: b >= 2 * a,
            middle("conditional", few, amplification),
            middle("conditional", many, amplification),
        ),
        "bounded-writes-less": guess(
            lambda a, b: b <= a / 2,
            middle("conditional", many, abandoned),
            middle("bounded", many, abandoned),
        ),
        "bounded-gives-up": guess(
            lambda a, b: a == 0 and b >= 1,
            total("bounded", few, "rejected"),
            total("bounded", many, "rejected"),
        ),
        "bounded-is-slower": guess(
            lambda a, b, c, d: b > a and d <= c,
            middle("conditional", few, "seconds"),
            middle("bounded", few, "seconds"),
            middle("conditional", many, "seconds"),
            middle("bounded", many, "seconds"),
        ),
        "library-writes-least": guess(
            lambda a, b, c, d, e: a <= min(b, c) and d > e,
            total("operation-id", many, abandoned),
            total("conditional", many, abandoned),
            total("bounded", many, abandoned),
            total("operation-id", many, "rejected"),
            total("bounded", many, "rejected"),
        ),
    }


def _at(line: dict) -> float:
    return datetime.fromisoformat(line["at"]).timestamp()
