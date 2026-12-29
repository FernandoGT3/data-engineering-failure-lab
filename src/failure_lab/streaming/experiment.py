"""Runs the consumers over a capture, breaks what the case says, and judges what is left."""

import json
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from functools import cached_property, partial
from pathlib import Path

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition

from failure_lab.journal import read_journal
from failure_lab.streaming import services
from failure_lab.streaming.capture import (
    Capture,
    capture,
    control_places,
    expire,
    places,
    release,
)
from failure_lab.streaming.consumer import EXIT_UNPROVEN, as_positions, as_rows
from failure_lab.streaming.identities import study
from failure_lab.streaming.reconciliation import differences
from failure_lab.streaming.records import Partition, change_identity
from failure_lab.streaming.reference import CURRENT, RELATIONS, digest, expected_state
from failure_lab.streaming.scenarios import CASES, STRATEGIES, Strategy
from failure_lab.streaming.transactions import open_sink
from failure_lab.streaming.workload import KEYS, Change
from failure_lab.validation import State, compare_states

GROUP_SIZE = 10
ATTEMPT_SECONDS = 180
EXPIRED = 6  # records that are deleted beyond the furthest consumer
Cell = tuple[str, str]  # case and strategy


@dataclass(frozen=True)
class Options:
    seed: int = 42
    orders: int = 20
    group_size: int = GROUP_SIZE
    kill_group: int | None = None  # the middle one by default


class Judge:
    """What the sink should contain, at the end and after any part of the log."""

    def __init__(self, captured: Capture) -> None:
        self._changes = captured.changes
        self._transactions = captured.transactions
        self.target = captured.target
        self.points = {
            (point := json.loads(path.read_text()))["label"]: point
            for path in sorted(captured.directory.glob("point-*.json"))
        }
        self._first: dict[tuple, tuple[Partition, int]] = {}
        self._tx_of: dict[tuple, str] = {}
        for record in captured.records:
            identity = change_identity(record)
            if identity is None or record.value["op"] == "r":
                continue
            self._first.setdefault(identity, (record.place, record.offset))
            self._tx_of[identity] = record.value["transaction"]["id"].partition(":")[0]

    @cached_property
    def truth(self) -> State:
        return expected_state(self._changes)

    @cached_property
    def source_states(self) -> list[dict[str, str]]:
        """Each state that somebody could have read in the source, between two transactions."""
        done: list[Change] = []
        states = [digest(expected_state(done))]
        for transaction in self._transactions:
            done += transaction.changes
            states.append(digest(expected_state(done)))
        return states

    def was_in_source(self, state: dict[str, str], history: bool) -> bool:
        names = RELATIONS if history else CURRENT
        return any(all(state[n] == known[n] for n in names) for known in self.source_states)

    def _is_before(self, change: Change, positions: dict[Partition, int]) -> bool:
        place, offset = self._first[change.identity]
        return offset < positions.get(place, 0)

    def after(self, positions: dict[Partition, int]) -> State:
        """The effect of each change that is in the log before these positions, once."""
        return expected_state(c for c in self._changes if self._is_before(c, positions))

    def torn(self, positions: dict[Partition, int]) -> int:
        """Transactions of which only some changes are in the log before these positions."""
        return sum(
            len({self._is_before(change, positions) for change in transaction.changes}) > 1
            for transaction in self._transactions
        )

    def of_transactions(self, published: set[str]) -> State:
        """The effect of these transactions of the source, each as a whole."""
        return expected_state(
            change
            for transaction in self._transactions
            if self._tx_of.get(transaction.changes[0].identity) in published
            for change in transaction.changes
        )


class Run:
    """One strategy in one case, in a directory and with a consumer group of its own."""

    def __init__(self, name: str, directory: Path, case: str, strategy: str, options: Options):
        self.case_name, self.strategy_name = case, strategy
        self.case, self.strategy, self.options = CASES[case], STRATEGIES[strategy], options
        self.directory = directory / "runs" / f"{case}--{strategy}"
        self.directory.mkdir(parents=True)
        self._capture_name, self._target_file = name, directory / "target.json"
        self.places = places(name)
        if self.strategy.whole_transactions:
            self.places += control_places(name)
        self.group = f"{name}.{case}.{strategy}"
        self.sink = self.directory / "sink.duckdb"
        self.journal = self.directory / "journal.jsonl"
        self.attempts: list[dict] = []

    def start(self, kill_group: int | None = None, skip_expired=False) -> subprocess.Popen:
        number = len(self.attempts) + 1
        config = {
            "strategy": self.strategy_name,
            "attempt": number,
            "bootstrap": services.BOOTSTRAP,
            "group": self.group,
            "partitions": self.places,
            "target": str(self._target_file),
            "sink": str(self.sink),
            "journal": str(self.journal),
            "group_size": self.options.group_size,
            "kill_after": self.case.kill_after if kill_group else None,
            "kill_group": kill_group,
            "read_first": self.case.read_first,
            "skip_expired": skip_expired,
        }
        path = self.directory / f"attempt-{number}.json"
        path.write_text(json.dumps(config, indent=2) + "\n")
        self.attempts.append({"attempt": number})
        self._started = time.monotonic()
        with (self.directory / f"attempt-{number}.log").open("w") as log:
            return subprocess.Popen(
                [sys.executable, "-m", "failure_lab.streaming.consumer", str(path)],
                stdout=log,
                stderr=subprocess.STDOUT,
            )

    def finish(self, process: subprocess.Popen, judge: Judge) -> dict:
        """Wait for the process, then look at Kafka and at the sink from outside."""
        try:
            code = process.wait(ATTEMPT_SECONDS)
        finally:
            process.kill()
        observed = self.attempts[-1]
        confirmed = confirmed_offsets(self.group, self.places)
        sink = open_sink(self.sink, self.strategy_name)
        state, stored = sink.state(), sink.positions()
        self.signatures = getattr(sink, "reconciled", dict)() | {"end": sink.signatures()}
        self.unproven = sink.unproven()
        checks = sink.failed_checks()
        sink.close()
        claimed = stored if self.strategy.position_in_sink else confirmed
        if not self.case.history:
            progress = None  # what a snapshot contains cannot be told from positions
        elif self.strategy.whole_transactions:
            progress = _relation(judge.of_transactions(self._published()), state)
        else:
            progress = _relation(judge.after(claimed), state)
        observed |= {
            "exit_code": code,
            "seconds": round(time.monotonic() - self._started, 2),
            "confirmed": as_rows(confirmed),
            "stored": as_rows(stored),
            "lag": sum(judge.target[place] - confirmed.get(place, 0) for place in self.places),
            "progress": progress,
            "failed_checks": checks,
        }
        self.state = state
        return observed

    def _published(self) -> set[str]:
        lines = read_journal(self.journal)
        return {tx for x in lines if x["step"] == "persisted" for tx in x["published"]}

    def _reconcile(self, judge: Judge) -> dict[str, dict[str, int]]:
        """At each point at which both sides are known. The lab's own truth has no part in this."""
        result = {}
        for label, found in self.signatures.items():
            compared = differences(judge.points[label]["signatures"], found)
            if not self.case.history:  # a snapshot does not say how often a row was changed
                del compared["versions"]
            result[label] = compared
        return result

    def judge(self, judge: Judge) -> dict:
        lines = read_journal(self.journal)
        received = Counter(
            tuple(place) for x in lines if x["step"] == "received" for place in x["offsets"]
        )
        outcomes: Counter = Counter()
        committed = {(x["attempt"], x["group"]) for x in lines if x["step"] == "persisted"}
        for line in lines:
            if line["step"] == "applied" and (line["attempt"], line["group"]) in committed:
                outcomes += Counter(line["outcomes"])
        relations = RELATIONS if self.case.history else {n: RELATIONS[n] for n in CURRENT}
        divergences = compare_states(judge.truth, self.state, relations)
        history = Counter(self.state["order_changes"])
        expected = Counter(judge.truth["order_changes"])
        last = self.attempts[-1]
        conformant = not divergences
        success = last["exit_code"] == 0 and last["lag"] == 0
        if last["exit_code"] == EXIT_UNPROVEN:
            outcome = "unproven"
        else:
            outcome = "right" if conformant else "wrong"
        exits = [attempt["exit_code"] for attempt in self.attempts[:-1]]
        interrupted = [-9, 1] if self.case.expire else [-9] if self.case.kill_after else exits
        expected_outcome = self.case.expected(self.strategy_name)
        views = _views(lines, judge, self.strategy, self.case.history)
        as_planned = exits == interrupted and (success or outcome == "unproven")
        kept = (not self.strategy.commit_order or views["never_in_source"] == 0) and (
            not self.strategy.whole_transactions or not views["torn"]
        )
        held = [x["held"] for x in lines if x["step"] == "persisted" and x["held"]]
        history_known = self.case.history
        result = {
            "case": self.case_name,
            "strategy": self.strategy_name,
            "incident": self.case.incident,
            "options": asdict(self.options),
            "attempts": self.attempts,
            "reported_success": success,
            "outcome": outcome,
            "integrity_status": "conformant" if conformant else "violated",
            "hypothesis": {
                "outcome": expected_outcome,
                "held": as_planned and kept and outcome == expected_outcome,
                # Not the same as held: some hypotheses are known to be wrong.
                "as_documented": as_planned
                and kept
                and outcome == self.case.documented(self.strategy_name),
                "kept_whole_transactions": kept,
            },
            "order_changes_lost": (expected - history).total() if history_known else None,
            "order_changes_repeated": (history - expected).total() if history_known else None,
            "revenue_cents": {
                "expected": _revenue(judge.truth),
                "observed": _revenue(self.state),
            },
            "records": {
                "in_log": sum(judge.target[place] for place in self.places),
                "skipped": sum(
                    x["available"] - x["wanted"] for x in lines if x["step"] == "records-skipped"
                ),
                "received": received.total(),
                "received_again": received.total() - len(received),
                "outcomes": dict(outcomes),
            },
            "views": views,
            "held_back": {name: max(x[name] for x in held) for name in held[0]} if held else {},
            "unproven": self.unproven,
            "reconciliation": self._reconcile(judge),
            "failed_checks": last["failed_checks"],
            "divergences": [asdict(d) for d in divergences],
        }
        text = json.dumps(result, indent=2, default=str) + "\n"
        (self.directory / "result.json").write_text(text)
        state = json.dumps(self.state, indent=1, default=str) + "\n"
        (self.directory / "state.json").write_text(state)
        return result


def _relation(claimed: State, observed: State) -> str:
    """Whether the effects in the sink are the ones that the confirmed progress stands for."""
    if digest(claimed) == digest(observed):
        return "in step"
    wanted, found = Counter(claimed["order_changes"]), Counter(observed["order_changes"])
    if (wanted - found) and not (found - wanted):
        return "fewer effects than progress"
    if (found - wanted) and not (wanted - found):
        return "more effects than progress"
    return "different"


def _views(lines: list[dict], judge: Judge, strategy: Strategy, history: bool) -> dict:
    """What somebody saw who read the sink after each of its transactions, and at the end.

    * ``wrong``: not the effect, once, of what was written so far, or of what the consumer skipped
      because its progress said that it was written. Being late is not wrong.
    * ``torn``: a part of a transaction of the source could be seen without the rest of it.
    * ``never_in_source``: a state that the source did not have at any time. That also happens
      without torn transactions, if they are written in another order.
    * ``same_as_middle``: the tables were what the source had in the middle of the experiment.

    After a snapshot the first two cannot be told, because it does not say what it contains.
    """
    reached: dict[Partition, int] = {}
    group: dict[Partition, int] = {}
    published: set[str] = set()
    views: Counter = Counter()
    each = []
    middle = judge.points.get("middle")
    middle = middle and judge.source_states[middle["transactions"]]
    for line in lines:
        if line["step"] == "received":
            group = as_positions(line["next"])
        progress = {"started": as_positions(line.get("start", [])), "persisted": group}
        for place, offset in progress.get(line["step"], {}).items():
            reached[place] = max(offset, reached.get(place, 0))
        published |= set(line.get("published") or ())
        if line["step"] not in ("persisted", "finished"):
            continue
        state = line["state"]
        views["observed"] += 1
        before = views.copy()
        views["never_in_source"] += not judge.was_in_source(state, history)
        views["same_as_middle"] += bool(middle) and all(
            state[table] == middle[table] for table in KEYS
        )
        if not history:
            each.append(_view(line, views - before))
            continue
        whole = strategy.whole_transactions
        expected = digest(judge.of_transactions(published) if whole else judge.after(reached))
        views["wrong"] += state != expected
        views["torn"] += (
            # Rows, and not totals: those depend on the order, which "complete" does not promise.
            any(state[name] != expected[name] for name in ("orders", "order_items"))
            if whole
            else judge.torn(reached) > 0
        )
        each.append(_view(line, views - before))
    names = ("observed", "never_in_source", "same_as_middle") + ("wrong", "torn") * history
    return {"wrong": None, "torn": None} | {n: views[n] for n in names} | {"each": each}


def _view(line: dict, found: Counter) -> dict:
    """One look at the sink: after which group, and what was wrong with it."""
    return {
        "attempt": line["attempt"],
        "group": line.get("group"),  # none for the look at the end
        "found": sorted(set(found) - {"same_as_middle"}),
    }


def _revenue(state: State) -> int:
    return sum(row[2] for row in state["daily_revenue"])


def confirmed_offsets(group: str, wanted: list[Partition]) -> dict[Partition, int]:
    """What Kafka has for the group, asked by somebody who is not the consumer."""
    observer = Consumer({"bootstrap.servers": services.BOOTSTRAP, "group.id": group})
    try:
        found = observer.committed([TopicPartition(*place) for place in wanted], timeout=30)
    finally:
        observer.close()
    return {(p.topic, p.partition): p.offset for p in found if p.offset >= 0}


def rewind(group: str, positions: dict[Partition, int]) -> None:
    """What an operator does with ``kafka-consumer-groups.sh --reset-offsets``."""
    wanted = [TopicPartition(*place, offset) for place, offset in positions.items()]
    request = [ConsumerGroupTopicPartitions(group, wanted)]
    admin = services.kafka_admin()
    for future in admin.alter_consumer_group_offsets(request).values():
        for partition in future.result(30).topic_partitions:
            if partition.error:
                raise services.ServicesError(str(partition.error))


def _interrupt(captured: Capture, judge: Judge, run: Run) -> None:
    """The part of a run before its fault, if the case has one."""
    options = run.options
    if run.case.kill_after:
        total = -(-sum(captured.target[place] for place in run.places) // options.group_size)
        run.finish(run.start(options.kill_group or (total + 1) // 2), judge)
    elif run.case.rewind:
        run.finish(run.start(), judge)
        rewind(run.group, {place: captured.target[place] // 2 for place in run.places})


def _expire(captured: Capture, runs: list[Run]) -> None:
    """Kafka deletes records that no consumer has read, of the partition with the most left."""
    done = {
        place: max(dict(_offsets(run)).get(place, 0) for run in runs)
        for place in places(captured.name)
        if place[0].endswith(".order_items")
    }
    place = max(done, key=lambda place: captured.target[place] - done[place])
    expire(place, min(done[place] + EXPIRED, captured.target[place]))


def _offsets(run: Run) -> list[tuple[Partition, int]]:
    last = run.attempts[-1]
    return [
        *as_positions(last["confirmed"]).items(),
        *as_positions(last["stored"]).items(),
    ]


def _finish(judge: Judge, run: Run) -> dict:
    if run.case.expire:
        run.finish(run.start(), judge)  # it stops, because its next record is gone
    run.finish(run.start(skip_expired=run.case.expire), judge)
    return run.judge(judge)


def run_cases(cells: Iterable[Cell], options: Options, root: Path, jobs: int = 4) -> list[dict]:
    """Each kind of capture is made once, and all of its consumers read the same log.

    Captures wait for each other, but not for the consumers of the one before.
    """
    cells = list(cells)
    kinds = list(dict.fromkeys(CASES[case].capture for case, _ in cells))
    with ThreadPoolExecutor(jobs) as consumers, ThreadPoolExecutor(3) as captures:
        done = captures.map(
            lambda kind: _run_kind(
                kind, [c for c in cells if CASES[c[0]].capture == kind], options, root, consumers
            ),
            kinds,
        )
        results = {cell: result for part in done for cell, result in part.items()}
    return [results[cell] for cell in cells]


def _run_kind(
    kind: str, cells: list[Cell], options: Options, root: Path, pool: ThreadPoolExecutor
) -> dict[Cell, dict]:
    live: list[tuple[Run, subprocess.Popen]] = []

    def start_live(name: str, directory: Path) -> None:
        for case, strategy in cells:
            if case == "healthy":
                run = Run(name, directory, case, strategy, options)
                live.append((run, run.start()))

    results: dict[Cell, dict] = {}
    try:
        with services.exclusive_use():
            captured = capture(kind, options.seed, options.orders, root, start_live)
        try:
            judge = Judge(captured)
            path = captured.directory / "identities.json"
            path.write_text(json.dumps(study(captured.records), indent=2) + "\n")
            for run, process in live:
                run.finish(process, judge)
                results["healthy", run.strategy_name] = run.judge(judge)
            runs = [
                Run(captured.name, captured.directory, case, strategy, options)
                for case, strategy in cells
                if case != "healthy"
            ]
            list(pool.map(partial(_interrupt, captured, judge), runs))
            if expiring := [run for run in runs if run.case.expire]:
                _expire(captured, expiring)
            for run, result in zip(runs, pool.map(partial(_finish, judge), runs), strict=True):
                results[run.case_name, run.strategy_name] = result
        finally:
            with services.exclusive_use():  # nobody stops Kafka Connect in the meantime
                release(captured.name)
    finally:
        for _, process in live:
            process.kill()
    for (case, strategy), result in results.items():
        result["evidence"] = str(captured.directory / "runs" / f"{case}--{strategy}")
    return results
