"""Lets writers fail and meet as a case says, and judges what they leave behind."""

import json
import os
import secrets
import signal
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path

from sqlalchemy import text

from failure_lab.journal import read_journal
from failure_lab.lakehouse import catalogs
from failure_lab.lakehouse.connection import LosesTheReply
from failure_lab.lakehouse.inspection import FILE_KINDS, Inspection, revenue
from failure_lab.lakehouse.reference import Outcome, outcome, serial_outcomes
from failure_lab.lakehouse.scenarios import (
    CASES,
    COMMITTED,
    DATA,
    MANIFESTS,
    METADATA,
    PLANNED,
    STRATEGIES,
    SWAPPING,
    Options,
)
from failure_lab.lakehouse.tables import RELATIONS, digest
from failure_lab.lakehouse.workload import Operation, at_the_same_time, one_after_the_other
from failure_lab.lakehouse.writer import (
    EXIT_REJECTED,
    OPERATION_ID,
    URI_VARIABLE,
    as_arrow,
    make_plan,
    table_properties,
)
from failure_lab.provenance import provenance
from failure_lab.validation import compare_states

SECONDS = 120  # when to give up waiting for a process
KILLED = -signal.SIGKILL
Cell = tuple[str, str]  # case and strategy

# Which files nobody refers to while a writer is stopped at a point. This is how the lab knows that
# the fault took place where it was meant to, and not a moment earlier or later.
LEFT_BEHIND = {
    PLANNED: set(),
    DATA: {"data"},
    MANIFESTS: {"data", "manifest"},
    METADATA: {"data", "manifest", "manifest-list", "metadata"},
    SWAPPING: {"data", "manifest", "manifest-list", "metadata"},
    COMMITTED: set(),
}


class ExperimentError(RuntimeError):
    """The experiment itself went wrong. It says nothing about the strategy."""


class Process:
    """A writer, seen from outside."""

    def __init__(self, run: "Run", name: str, attempt: int, operations, strike, port) -> None:
        self.name, self.attempt = name, attempt
        config = {
            "writer": name,
            "attempt": attempt,
            "strategy": run.strategy_name,
            "catalog": run.name,
            "warehouse": catalogs.warehouse(run.directory),
            "journal": str(run.journal),
            "marks": str(run.directory / f"marks-{name}.json"),
            "strike": strike,
            "operations": [operation.as_dict() for operation in operations],
        }
        path = run.directory / f"{name}-{attempt}.json"
        path.write_text(json.dumps(config, indent=2) + "\n")
        self._log = path.with_suffix(".log")
        address = catalogs.uri(run.kind, run.directory, port or catalogs.PORT)
        with self._log.open("w") as log:
            self._process = subprocess.Popen(
                [sys.executable, "-W", "ignore", "-m", "failure_lab.lakehouse.writer", str(path)],
                env={**os.environ, URI_VARIABLE: address},
                stdout=log,
                stderr=subprocess.STDOUT,
            )

    @property
    def running(self) -> bool:
        return self._process.poll() is None

    def wait_until_frozen(self) -> None:
        """Until the kernel says that the whole process is stopped."""
        stat = Path(f"/proc/{self._process.pid}/stat")

        def stopped() -> bool:
            if not self.running:
                raise ExperimentError(f"{self.name} ended before it was stopped: {self.output()}")
            return stat.read_text().rpartition(")")[2].split()[0] == "T"

        wait_until(f"{self.name} is stopped", stopped)

    def go_on(self) -> None:
        self._process.send_signal(signal.SIGCONT)

    def kill(self) -> None:
        self._process.kill()

    def finish(self) -> int:
        try:
            return self._process.wait(SECONDS)
        finally:
            self._process.kill()

    def output(self) -> str:
        return self._log.read_text()[-2000:]


class Run:
    """One case with one strategy, with a table, a catalog entry and a directory of its own."""

    def __init__(self, case: str, strategy: str, options: Options, kind: str, root: Path) -> None:
        self.case_name, self.strategy_name, self.kind = case, strategy, kind
        self.case, self.strategy, self.options = CASES[case], STRATEGIES[strategy], options
        self.directory = root / f"{case}--{strategy}"
        self.directory.mkdir(parents=True)
        self.name = f"{root.name}.{case}.{strategy}"
        self.journal = self.directory / "journal.jsonl"
        self.catalog = catalogs.prepare(self.name, kind, self.directory, self._properties())
        self.attempts: list[dict] = []
        self.looks: list[dict] = []
        self.reads: list[dict] = []
        self.problems: list[str] = []  # why this was not the experiment that it was meant to be
        self.started = time.monotonic()

    def _properties(self) -> dict[str, str]:
        return table_properties(self.strategy)

    def start(
        self, name: str, operations: Sequence[Operation], strike: dict | None = None, port=None
    ) -> Process:
        attempt = 1 + sum(attempt["writer"] == name for attempt in self.attempts)
        self.attempts.append({"writer": name, "attempt": attempt, "exit_code": None})
        return Process(self, name, attempt, operations, strike, port)

    def finish(self, process: Process) -> int:
        code = process.finish()
        key = {"writer": process.name, "attempt": process.attempt}
        next(a for a in self.attempts if key.items() <= a.items())["exit_code"] = code
        if code not in (0, EXIT_REJECTED, KILLED) and not self.case.reply_lost:
            self.problems.append(f"{process.name} failed: {process.output()}")
        return code

    def inspect(self) -> Inspection:
        """Through the catalog's own table, so that PyIceberg cannot hide what is there."""
        with self.catalog.engine.connect() as db:
            found = db.execute(
                text("select metadata_location from iceberg_tables where catalog_name = :name"),
                {"name": self.name},
            )
            return Inspection(found.scalar_one())

    def look(self, label: str) -> dict:
        self.looks.append(self.inspect().look(label))
        return self.looks[-1]

    def check(self, what: str, true: bool) -> None:
        if not true:
            self.problems.append(what)

    def check_stop(self, before: dict, here: dict, point: str) -> None:
        """The journal says that the process stopped there. Do the files and the catalog agree?"""
        new = {
            kind
            for kind, files in here["storage"].items()
            if set(files["unreferenced"]) - set(before["storage"][kind]["unreferenced"])
        }
        self.check(f"{point}, but these files are left: {sorted(new)}", new == LEFT_BEHIND[point])
        moved = here["metadata"] != before["metadata"]
        self.check(f"{point}, and the table changed: {moved}", moved == (point == COMMITTED))
        if point != COMMITTED:
            self.check("readers saw an unfinished operation", here["state"] == before["state"])


# --- the cases ------------------------------------------------------------------------------------


def _single(run: Run) -> tuple[list[Operation], list[Operation]]:
    """F15, and the case without a fault: one writer, and the same again after it was stopped."""
    operations = one_after_the_other(run.options.seed, run.options.orders)
    if run.case.operation is None:
        writer = run.start("writer", operations)
        run.reads = _read_all_the_time(run, writer)
        run.check("the writer did not succeed", run.finish(writer) == 0)
        run.look("end")
        return operations, []

    strike = {"operation": run.case.operation, "point": run.case.point}
    if run.case.reply_lost:
        proxy = LosesTheReply(catalogs.PORT)
        writer = run.start("writer", operations, {**strike, "how": "freeze"}, proxy.port)
        writer.wait_until_frozen()
        proxy.arm()
        writer.go_on()
        code = run.finish(writer)
        proxy.close()
        run.check("the catalog had not committed", proxy.confirmed)
        run.check(f"the writer ended with {code}, not with an error", code == 1)
        run.check_stop(_before(run, operations), run.look("reply lost"), COMMITTED)
    else:
        code = run.finish(run.start("writer", operations, {**strike, "how": "kill"}))
        run.check(f"the writer ended with {code}, not by SIGKILL", code == KILLED)
        run.check_stop(_before(run, operations), run.look("killed"), run.case.point)
    run.check("the writer did not succeed", run.finish(run.start("writer", operations)) == 0)
    run.look("end")
    return operations, []


def _before(run: Run, operations: list[Operation]) -> dict:
    """The table before the operation that was interrupted. Nobody has looked at it then, so this is
    what the business meant, and the version that the catalog had confirmed last."""
    position = [operation.id for operation in operations].index(run.case.operation)
    confirmed = [
        x["metadata"]
        for x in read_journal(run.journal)
        if x["step"] == "confirmed" and x["operation"] == operations[position - 1].id
    ]
    return {
        "metadata": confirmed[-1],
        "state": digest(outcome(operations[:position]).state),
        "storage": {kind: {"unreferenced": []} for kind in FILE_KINDS},
    }


def _two(run: Run) -> tuple[list[Operation], list[Operation]]:
    """F16: the second writer is stopped at a known point, and the first one commits meanwhile."""
    met = at_the_same_time(run.case.work, run.options.seed, run.options.orders)
    _fill(run, met.before)
    before = run.look("before")
    strike = {"operation": met.second.id, "point": run.case.point, "how": "freeze"}
    second = run.start("second", [met.second], strike)
    second.wait_until_frozen()
    run.check_stop(before, run.look("second stopped"), run.case.point)

    if run.case.ending == "replaced":
        # Somebody took the silence for a crash, and started the same work again.
        run.check("the replacement failed", run.finish(run.start("other", [met.second])) == 0)
        concurrent = [met.second]
    else:
        first = run.start("first", met.first)
        if run.case.ending == "killed":
            _wait_for_the_lock(run)
            run.check("the first writer did not wait", first.running)
            run.look("first waits")
            second.kill()
            run.check("the second writer was not killed", run.finish(second) == KILLED)
        run.check("the first writer failed", run.finish(first) == 0)
        concurrent = [*met.first, met.second]
    run.look("first committed")

    if run.case.ending == "killed":
        run.finish(run.start("second", [met.second]))
    else:
        second.go_on()
        run.finish(second)
    run.look("end")
    planned = [x for x in read_journal(run.journal) if x["step"] == "planned"]
    known = {x["writer"]: x["planned_for"] for x in reversed(planned)}  # the first plan of each
    run.check(f"they did not start from one snapshot: {known}", len(set(known.values())) == 1)
    return list(met.before), concurrent


def _fill(run: Run, operations: Iterable[Operation]) -> None:
    for operation in operations:
        rows = as_arrow(make_plan(operation, {}).write)
        run.catalog.load_table(catalogs.IDENTIFIER).append(
            rows, snapshot_properties={OPERATION_ID: operation.id}
        )


def _wait_for_the_lock(run: Run) -> None:
    """Until the first writer has asked the catalog, which must keep it waiting."""

    def asked() -> bool:
        return any(
            x["writer"] == "first" and x.get("point") == METADATA for x in read_journal(run.journal)
        )

    wait_until("the first writer asks the catalog", asked)
    time.sleep(0.3)  # enough for an answer, if there were one


def _read_all_the_time(run: Run, writer: Process) -> list[dict]:
    """What a reader sees that asks again and again, while the writer does all of its work."""
    seen: list[dict] = []
    while writer.running:
        found = run.inspect()
        if not seen or seen[-1]["snapshot"] != found.current:
            state = digest(found.state(found.current))
            seen.append({"snapshot": found.current, "state": state, "times": 0})
        seen[-1]["times"] += 1
        time.sleep(0.002)
    return seen


# --- the verdict ----------------------------------------------------------------------------------


def _judge(run: Run, before: list[Operation], concurrent: list[Operation]) -> dict:
    lines = read_journal(run.journal)
    rejected = {x["operation"] for x in lines if x["step"] == "rejected"}
    # An operation that another process has done in the meantime is not lost.
    rejected -= {x["operation"] for x in lines if x["step"] == "done"}
    done = [operation for operation in concurrent if operation.id not in rejected]
    of_one_writer = [o.id for o in concurrent if o.id != concurrent[-1].id]
    possible = serial_outcomes(before, done, of_one_writer) if concurrent else [outcome(before)]
    reported = {
        x["operation"]: tuple(x["effects"]) for x in lines if x["step"] == "done" and "effects" in x
    }
    final = run.inspect()
    state = final.state(final.current)
    matching = [o for o in possible if digest(o.state) == digest(state)]
    # The same table is not enough. If a writer says that it paid an order, then the order in which
    # the table makes sense must be one in which it did.
    honest = [o for o in matching if not concurrent or _tells(o, reported)]
    nearest = min(possible, key=lambda o: len(compare_states(o.state, state, RELATIONS)))
    truth = (honest or matching or [nearest])[0]
    divergences = compare_states(truth.state, state, RELATIONS)
    result = "wrong" if not honest else "rejected" if rejected else "right"

    snapshots, storage = final.snapshots(), final.storage()
    seen = _views(final, before, done, of_one_writer)
    expected = run.case.expected(run.strategy_name)
    then = {s["id"]: s["state"] for s in snapshots}
    for look in (*run.looks, *run.reads):  # everything that somebody saw at the time
        known = then.get(look["snapshot"], look["state"])
        run.check(f"snapshot {look['snapshot']} is not what it was", look["state"] == known)
    run.check("two readers disagree", all(s["readers_agree"] for s in snapshots))
    run.check("needed files are missing", not any(storage[k]["missing"] for k in storage))
    # Where the result is right, nobody has seen half of an operation, unless it was two commits.
    kept = result == "wrong" or bool(seen["never_meant"]) == (
        run.strategy.split and run.case.point is None
    )
    keys = Counter(row[0] for row in state["orders"])
    return {
        "case": run.case_name,
        "strategy": run.strategy_name,
        "incident": run.case.incident,
        "catalog": run.kind,
        "options": asdict(run.options),
        "attempts": run.attempts,
        "problems": run.problems,
        "reported": {
            "done": sorted({x["operation"] for x in lines if x["step"] == "done"}),
            "rejected": sorted(rejected),
        },
        "outcome": result,
        "integrity_status": "conformant" if honest else "violated",
        "hypothesis": {
            "outcome": expected,
            "held": not run.problems and kept and result == expected,
            # Not the same as held: some hypotheses are known to be wrong.
            "as_documented": not run.problems
            and kept
            and result == run.case.documented(run.strategy_name),
        },
        "conflicts": _conflicts(lines),
        "rows": {"expected": len(truth.state["orders"]), "observed": len(state["orders"])},
        "orders_there_twice": sorted(key for key, n in keys.items() if n > 1),
        "revenue_cents": {"expected": revenue(truth.state), "observed": revenue(state)},
        "divergences": [asdict(d) for d in divergences],
        "views": seen,
        "reads": run.reads,
        "looks": run.looks,
        "storage": storage,
        "snapshots": snapshots,
        "versions": final.versions,
        "metadata": f"warehouse/{'/'.join(final.location.rsplit('/', 4)[1:])}",
        "seconds": round(time.monotonic() - run.started, 2),
    }


def _tells(found: Outcome, reported: dict[str, tuple[str, ...]]) -> bool:
    return all(set(found.effects[i]) == set(effects) for i, effects in reported.items())


def _conflicts(lines: list[dict]) -> dict:
    """Who noticed that the table had changed, and what the writer did about it."""
    refused = Counter(x["by"] for x in lines if x["step"] == "refused")
    return {
        "refused_by_catalog": refused["catalog"],
        "refused_by_library": refused["library"],
        # Those that reached the writer. The library repeats the others without a word.
        "told_to_writer": [x["kind"] for x in lines if x["step"] == "conflict"],
    }


def _views(final: Inspection, before, done, of_one_writer) -> dict:
    """What was current after each commit, against each state between two whole operations."""
    known = {digest(outcome(before[:n]).state) for n in range(len(before) + 1)}
    for n in range(len(done) + 1):
        for part in _parts(done, n, of_one_writer):
            known |= {digest(o.state) for o in serial_outcomes(before, part, of_one_writer)}
    states = [digest(final.state(version["snapshot"])) for version in final.versions]
    return {"observed": len(states), "never_meant": sum(state not in known for state in states)}


def _parts(done: list[Operation], size: int, of_one_writer: list[str]) -> Iterable[list]:
    """The sets of operations that can be finished while the others are not."""
    ids = [operation.id for operation in done if operation.id in of_one_writer]
    others = [operation for operation in done if operation.id not in of_one_writer]
    for own in range(len(ids) + 1):
        for number in range(len(others) + 1):
            if own + number == size:
                yield [o for o in done if o.id in ids[:own]] + others[:number]


def _run(cell: Cell, options: Options, kind: str, root: Path) -> dict:
    run = Run(*cell, options, kind, root)
    try:
        result = _judge(run, *(_two(run) if run.case.work else _single(run)))
    except Exception as error:
        raise ExperimentError(f"{' with '.join(cell)}: {error}") from error
    finally:
        run.catalog.engine.dispose()
    path = run.directory / "result.json"
    path.write_text(json.dumps(result, indent=1, default=str) + "\n")
    result["evidence"] = str(run.directory)
    return result


def cells_for(kind: str, cells: Iterable[Cell]) -> list[Cell]:
    """SQLite is a file. There is no reply that could get lost."""
    return [cell for cell in cells if kind == "postgres" or not CASES[cell[0]].reply_lost]


def run_cells(
    cells: Iterable[Cell], options: Options, kind: str, root: Path, jobs: int = 4
) -> list[dict]:
    catalogs.ensure(kind)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    directory = root / f"{stamp}-{kind}-{secrets.token_hex(4)}"
    directory.mkdir(parents=True)
    names = ("pyiceberg", "pyarrow", "duckdb", "sqlalchemy")
    about = {
        "catalog": kind,
        "options": asdict(options),
        "code": provenance(),
        "packages": {name: version(name) for name in names},
    }
    (directory / "experiment.json").write_text(json.dumps(about, indent=2) + "\n")
    with ThreadPoolExecutor(jobs) as pool:
        return list(
            pool.map(lambda cell: _run(cell, options, kind, directory), cells_for(kind, cells))
        )


def wait_until(what: str, condition, seconds: float = SECONDS) -> None:
    """Wait for something that can be observed. Time only decides when to give up."""
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            raise ExperimentError(f"gave up after {seconds:.0f} s waiting until {what}")
        time.sleep(0.02)
