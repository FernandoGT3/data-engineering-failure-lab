"""F17, and what expiring does to the memory of a table: runs the trials and judges them."""

import time
from dataclasses import asdict
from itertools import pairwise
from pathlib import Path

from failure_lab.journal import read_journal
from failure_lab.lakehouse import catalogs, recovery
from failure_lab.lakehouse.catalogs import IDENTIFIER
from failure_lab.lakehouse.cleaning import FORGOTTEN
from failure_lab.lakehouse.follower import Follower
from failure_lab.lakehouse.history import ASKED, FOLLOWED, RESENT
from failure_lab.lakehouse.inspection import Inspection
from failure_lab.lakehouse.maintenance import make_disposable, references, remove, stored
from failure_lab.lakehouse.memory import AGAIN, DROPPED, Undecided, ancestors
from failure_lab.lakehouse.past import answer
from failure_lab.lakehouse.reference import expected_state
from failure_lab.lakehouse.scenarios import METADATA, PLANNED, VARIANTS, Options
from failure_lab.lakehouse.stage import Stage
from failure_lab.lakehouse.tables import RELATIONS, digest
from failure_lab.lakehouse.trials import Trial
from failure_lab.lakehouse.workload import Action, Operation, one_after_the_other
from failure_lab.lakehouse.writer import EXIT_UNDECIDED, table_properties
from failure_lab.validation import compare_states

GOOD, TAKEN_BACK = 5, ("op-0006", "op-0007", "op-0008")  # the table goes back to operation 5
# What the business has decided. It is given to the reference, and to ``decided`` through its tool.
DECISIONS = {
    "one-was-wrong": {"op-0006": DROPPED, "op-0007": AGAIN, "op-0008": AGAIN},
    "all-again": dict.fromkeys(TAKEN_BACK, AGAIN),
    "none-again": dict.fromkeys(TAKEN_BACK, DROPPED),
    "nobody-decided": None,
    "hung-writer": {"op-0006": DROPPED},
    "expired": {},
    "expired-by-others": {},
    "taken-back-and-expired": dict.fromkeys(TAKEN_BACK, DROPPED),
}


def _stage(title: str, strategy: str, kind: str, root: Path) -> Stage:
    return Stage(title, strategy, kind, root, table_properties(VARIANTS["lineage"]))


def verdict(stage: Stage, trial: Trial, family: str, name: str, strategy: str, **found) -> dict:
    outcome, expected = found["outcome"], trial.expected[strategy]
    return {
        "family": family,
        "case": name,
        "strategy": strategy,
        "catalog": stage.kind,
        **found,
        "attempts": stage.attempts,
        "problems": stage.problems,
        "hypothesis": {
            "outcome": expected,
            "held": not stage.problems and outcome == expected if trial.predicted else None,
            "as_documented": not stage.problems and outcome == trial.documented(strategy),
        },
        "seconds": round(time.monotonic() - stage.started, 2),
    }


def current_after(stage: Stage, operation: str) -> int:
    """The snapshot that the catalog had confirmed for this operation, as its writer heard it."""
    confirmed = [
        x["snapshot"]
        for x in read_journal(stage.journal)
        if x["step"] == "confirmed" and x["operation"] == operation
    ]
    return int(confirmed[0])


# --- sent again -----------------------------------------------------------------------------------


def resent(name: str, strategy: str, options: Options, kind: str, root: Path) -> list[dict]:
    family = "RESENT" if name in RESENT else "FORGOTTEN"
    trial = (RESENT | FORGOTTEN)[name]
    stage = _stage(f"{name}--{strategy}", strategy, kind, root)
    operations = one_after_the_other(options.seed, options.orders)
    decisions, table = DECISIONS[name], lambda: stage.catalog.load_table(IDENTIFIER)
    done = operations
    hung = None
    if name == "hung-writer":
        done = operations[: GOOD + 1]
        stage.check("setup failed", stage.finish(stage.start("writer", done[:GOOD])) == 0)
        hung = stage.start(
            "hung", operations, {"operation": done[GOOD].id, "point": PLANNED, "how": "freeze"}
        )
        hung.wait_until_frozen()
    stage.check("the writer failed", stage.finish(stage.start("writer", done)) == 0)
    before = stage.look("done")
    stage.check("done, but wrong", before["state"] == digest(expected_state(done)))

    if name in RESENT or name.startswith("taken-back"):
        target = current_after(stage, done[GOOD - 1].id)
        if strategy == "decided" and decisions is not None:
            recovery.rollback(table(), target, decisions)
        else:
            recovery.plain_rollback(table(), target)
        back = stage.look("went back")
        good = digest(expected_state(done[:GOOD]))
        stage.check("the table did not go back", back["state"] == good != before["state"])
    if name in FORGOTTEN:
        expire = recovery.plain_expiry
        if strategy == "decided" and name != "expired-by-others":
            expire = recovery.expiry
        here = stage.inspect()
        expire(table(), recovery.all_but_current(table()))
        left = stage.look("expired")
        stage.check("snapshots are left", len(stage.inspect().table.snapshots()) == 1)
        stage.check("expiring changed the state", left["state"] == digest(here.state(here.current)))

    if hung:
        hung.go_on()
        code = stage.finish(hung)
    else:
        code = stage.finish(stage.start("writer", operations))
    stage.look("sent again")

    truth = _meant(operations, decisions)
    final = stage.inspect()
    state = final.state(final.current)
    said = {
        x["operation"]: x["step"]
        for x in read_journal(stage.journal)
        if x["step"] in ("done", "undecided") and (x["writer"] == "hung" or x["attempt"] == 2)
    }
    if code:
        unchanged = stage.looks[-1]["state"] == stage.looks[-2]["state"]
        outcome = "undecided" if code == EXIT_UNDECIDED else "failed"
        if not unchanged:
            outcome = "wrong"
    else:
        outcome = "right" if digest(state) == digest(truth) else "wrong"
        if decisions is None:  # success for something that nobody could know
            outcome = "wrong"
    result = verdict(
        stage,
        trial,
        family,
        name,
        strategy,
        outcome=outcome,
        said=said,
        divergences=[asdict(d) for d in compare_states(truth, state, RELATIONS)],
        rows={"expected": len(truth["orders"]), "observed": len(state["orders"])},
        metadata_bytes=Path(final.location.removeprefix("file://")).stat().st_size,
        looks=stage.looks,
        snapshots=final.snapshots(),
    )
    return [result | {"evidence": stage}]


def _meant(operations: list[Operation], decisions: dict[str, str] | None):
    """The reference: all operations, without those that the business has withdrawn."""
    if decisions is None:
        return expected_state(operations[:GOOD])
    dropped = {i for i, word in decisions.items() if word == DROPPED}
    return expected_state(o for o in operations if o.id not in dropped)


# --- asked about the past -------------------------------------------------------------------------


def asked(name: str, options: Options, kind: str, root: Path) -> list[dict]:
    """One table, and every strategy gets the same question about it."""
    stage = _stage(name, "lineage", kind, root)
    operations = one_after_the_other(options.seed, options.orders)
    table = lambda: stage.catalog.load_table(IDENTIFIER)  # noqa: E731
    fourth = operations[3].id
    known = 8  # how many operations readers could see at the moment in question

    if name in ("between-operations", "expired", "expired-and-cleaned", "published-late"):
        point = METADATA if name == "published-late" else PLANNED
        writer = stage.start(
            "writer", operations, {"operation": fourth, "point": point, "how": "freeze"}
        )
        writer.wait_until_frozen()
        moment, known = _now(), 3
        seen = stage.look("the moment")
        writer.go_on()
        stage.check("the writer failed", stage.finish(writer) == 0)
    else:
        stage.check("the writer failed", stage.finish(stage.start("writer", operations)) == 0)
        moment = _now()
        seen = stage.look("the moment")
    if name == "inside-an-operation":
        moment, known = _inside(stage, operations)
        seen = None
    elif name.endswith("a-rollback"):
        recovery.plain_rollback(table(), current_after(stage, operations[GOOD - 1].id))
        if name.startswith("after"):
            moment, known = _now(), GOOD
            seen = stage.look("the moment")
            stage.check("failed", stage.finish(stage.start("writer", operations)) == 0)
    elif name.startswith("expired"):
        gone = [
            int(s["id"])
            for s in stage.inspect().snapshots()
            if s["operation_id"] == operations[2].id
        ]
        recovery.plain_expiry(table(), gone)
        if name.endswith("cleaned"):
            _delete_unreferenced(stage)
    truth = expected_state(operations[:known])
    if seen:
        stage.check("readers saw something else then", seen["state"] == digest(truth))

    results = []
    now = stage.inspect()
    for strategy in ASKED[name].expected:
        found = answer(strategy, now, moment)
        outcome = "undecided" if found is None else "wrong"
        if found is not None and digest(found) == digest(truth):
            outcome = "right"
        results.append(
            verdict(
                stage,
                ASKED[name],
                "ASKED",
                name,
                strategy,
                outcome=outcome,
                moment_ms=moment,
                rows={
                    "expected": len(truth["orders"]),
                    "observed": None if found is None else len(found["orders"]),
                },
                looks=stage.looks,
            )
            | {"evidence": stage}
        )
    return results


def _now() -> int:
    """A moment with some distance from what happened before and from what comes next."""
    time.sleep(0.01)
    moment = time.time_ns() // 1_000_000
    time.sleep(0.01)
    return moment


def _inside(stage: Stage, operations: list[Operation]) -> tuple[int, int]:
    """Between two snapshots of one commit, and how many operations were visible then."""
    snapshots = stage.inspect().snapshots()
    for first, second in pairwise(snapshots):
        if not first["was_current"] and second["at_ms"] - first["at_ms"] >= 2:
            ids = [operation.id for operation in operations]
            return first["at_ms"] + 1, ids.index(first["operation_id"])
    stage.problems.append("no moment between two snapshots of one commit")
    return snapshots[0]["at_ms"], 1


def _delete_unreferenced(stage: Stage) -> None:
    """What F19 is about, here without any doubt: nobody else is at work."""
    table = stage.catalog.load_table(IDENTIFIER)
    needed = references(table)
    gone = [path for key, path in stored(table).items() if key not in needed]
    stage.check("there was nothing to delete", bool(gone))
    warehouse = catalogs.warehouse(stage.directory)
    make_disposable(warehouse, stage.name)
    remove(warehouse, stage.name, gone)


# --- followed -------------------------------------------------------------------------------------


def followed(name: str, options: Options, kind: str, root: Path) -> list[dict]:
    """One table, and every follower looks at it at the same two moments."""
    stage = _stage(name, "lineage", kind, root)
    operations = one_after_the_other(options.seed, options.orders)
    table = lambda: stage.catalog.load_table(IDENTIFIER)  # noqa: E731
    followers = [Follower(strategy) for strategy in FOLLOWED[name].expected]
    ninth = Operation("op-0009", (Action("place", "ord-90001", 4_200, "2026-01-06", True),))

    def work(todo: list[Operation]) -> None:
        stage.check("the writer failed", stage.finish(stage.start("writer", todo)) == 0)

    first = operations if name.startswith("taken") else operations[:GOOD]
    work(first)
    stage.look("first look")
    for follower in followers:
        follower.look(stage.inspect())
        same = sorted(follower.copy.values()) == sorted(expected_state(first)["orders"])
        stage.check(f"{follower.strategy} was wrong from the start", same)
    if name.startswith("taken"):
        target = current_after(stage, operations[GOOD - 1].id)
        recovery.plain_rollback(table(), target)
        if name.endswith("expired"):
            chain = {snapshot.snapshot_id for snapshot in ancestors(table().metadata)}
            everything = {snapshot.snapshot_id for snapshot in table().snapshots()}
            recovery.plain_expiry(table(), sorted(everything - chain))
        meant = [*operations[:GOOD], ninth]
        work([ninth])
    else:
        meant = operations
        work(operations)
        if name.startswith("expired"):
            recovery.plain_expiry(table(), recovery.all_but_current(table()))
    seen = stage.look("second look")
    truth = expected_state(meant)
    stage.check("the table is wrong", seen["state"] == digest(truth))

    orders = sorted(truth["orders"])
    return [
        verdict(
            stage,
            FOLLOWED[name],
            "FOLLOWED",
            name,
            follower.strategy,
            **_second_look(follower, stage.inspect(), orders),
            looks=stage.looks,
        )
        | {"evidence": stage}
        for follower in followers
    ]


def _second_look(follower: Follower, table: Inspection, orders: list[tuple]) -> dict:
    try:
        follower.look(table)
        outcome = "right" if sorted(follower.copy.values()) == orders else "wrong"
    except Undecided:
        outcome = "undecided"
    exist = {row[0] for row in orders}
    return {
        "outcome": outcome,
        "rows": {"expected": len(orders), "observed": len(follower.copy)},
        # Nothing in the table can do anything about these.
        "told_and_not_true": sorted(set(follower.told) - exist),
        "of_these_corrected": sorted(set(follower.corrected) - exist),
    }
