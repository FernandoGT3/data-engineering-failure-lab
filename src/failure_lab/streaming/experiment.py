"""Runs the consumers over a capture, breaks what the case says, and judges what is left."""

import json
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from functools import cached_property
from pathlib import Path

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, TopicPartition

from failure_lab.journal import read_journal
from failure_lab.streaming import services
from failure_lab.streaming.capture import Capture, capture, places, release
from failure_lab.streaming.consumer import as_positions, as_rows
from failure_lab.streaming.identities import study
from failure_lab.streaming.records import Partition, change_identity
from failure_lab.streaming.reference import RELATIONS, digest, expected_state
from failure_lab.streaming.scenarios import CASES, SCENARIOS, STRATEGIES
from failure_lab.streaming.sink import Sink, failed_checks
from failure_lab.streaming.workload import Change
from failure_lab.validation import State, compare_states

GROUP_SIZE = 10
ATTEMPT_SECONDS = 180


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
        self._first: dict[tuple, tuple[Partition, int]] = {}
        for record in captured.records:
            if (identity := change_identity(record)) is not None:
                self._first.setdefault(identity, (record.place, record.offset))

    @cached_property
    def truth(self) -> State:
        return expected_state(self._changes)

    @cached_property
    def source_states(self) -> set[str]:
        """Each state that somebody could have read in the source, between two transactions."""
        done: list[Change] = []
        states = {digest(expected_state(done))}
        for transaction in self._transactions:
            done += transaction.changes
            states.add(digest(expected_state(done)))
        return states

    def after(self, positions: dict[Partition, int]) -> State:
        """The effect of each change that is in the log before these positions, once."""
        return expected_state(
            change
            for change in self._changes
            if (first := self._first[change.identity])[1] < positions.get(first[0], 0)
        )


class Run:
    """One strategy in one case, in a directory and with a consumer group of its own."""

    def __init__(self, name: str, directory: Path, case: str, strategy: str, options: Options):
        self.case_name, self.strategy_name = case, strategy
        self.case, self.strategy, self.options = CASES[case], STRATEGIES[strategy], options
        self.directory = directory / "runs" / f"{case}--{strategy}"
        self.directory.mkdir(parents=True)
        self._capture_name, self._target_file = name, directory / "target.json"
        self.group = f"{name}.{case}.{strategy}"
        self.sink = self.directory / "sink.duckdb"
        self.journal = self.directory / "journal.jsonl"
        self.attempts: list[dict] = []

    def start(self, kill_group: int | None = None) -> subprocess.Popen:
        number = len(self.attempts) + 1
        config = {
            "strategy": self.strategy_name,
            "attempt": number,
            "bootstrap": services.BOOTSTRAP,
            "group": self.group,
            "partitions": places(self._capture_name),
            "target": str(self._target_file),
            "sink": str(self.sink),
            "journal": str(self.journal),
            "group_size": self.options.group_size,
            "kill_after": self.case.kill_after if kill_group else None,
            "kill_group": kill_group,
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
        confirmed = confirmed_offsets(self.group, list(judge.target))
        sink = Sink(self.sink, self.strategy)
        state, stored = sink.state(), sink.positions()
        sink.close()
        claimed = stored if self.strategy.position_in_sink else confirmed
        observed |= {
            "exit_code": code,
            "seconds": round(time.monotonic() - self._started, 2),
            "confirmed": as_rows(confirmed),
            "stored": as_rows(stored),
            "lag": sum(end - confirmed.get(place, 0) for place, end in judge.target.items()),
            "progress": _relation(judge.after(claimed), state),
            "failed_checks": failed_checks(self.sink),
        }
        self.state = state
        return observed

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
        divergences = compare_states(judge.truth, self.state, RELATIONS)
        history = Counter(self.state["order_changes"])
        expected = Counter(judge.truth["order_changes"])
        last = self.attempts[-1]
        conformant = not divergences
        success = last["exit_code"] == 0 and last["lag"] == 0
        killed = [a["exit_code"] for a in self.attempts[:-1]] == [-9]
        as_planned = success and (killed or self.case.kill_after is None)
        result = {
            "case": self.case_name,
            "strategy": self.strategy_name,
            "incident": self.case.incident,
            "options": asdict(self.options),
            "attempts": self.attempts,
            "reported_success": success,
            "integrity_status": "conformant" if conformant else "violated",
            "hypothesis": {
                "integrity_status": "conformant"
                if self.strategy_name in self.case.correct
                else "violated",
                "held": as_planned and conformant == (self.strategy_name in self.case.correct),
            },
            "order_changes_lost": (expected - history).total(),
            "order_changes_repeated": (history - expected).total(),
            "revenue_cents": {
                "expected": _revenue(judge.truth),
                "observed": _revenue(self.state),
            },
            "records": {
                "in_log": sum(judge.target.values()),
                "received": received.total(),
                "received_again": received.total() - len(received),
                "outcomes": dict(outcomes),
            },
            "views": _views(lines, judge),
            "failed_checks": last["failed_checks"],
            "divergences": [asdict(d) for d in divergences],
        }
        text = json.dumps(result, indent=2, default=str) + "\n"
        (self.directory / "result.json").write_text(text)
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


def _views(lines: list[dict], judge: Judge) -> dict[str, int]:
    """What somebody saw who read the sink after each of its transactions, and at the end.

    * ``wrong``: not the effect, once, of what was written so far, or of what the consumer skipped
      because its progress said that it was written. Being late is not wrong.
    * ``never_in_source``: a state that the source did not have at any time. A transaction of the
      source is spread over partitions, so this also happens without any fault.
    """
    reached: dict[Partition, int] = {}
    group: dict[Partition, int] = {}
    views = Counter(observed=0, wrong=0, never_in_source=0)
    for line in lines:
        if line["step"] == "received":
            group = as_positions(line["next"])
        progress = {"started": as_positions(line.get("start", [])), "persisted": group}
        for place, offset in progress.get(line["step"], {}).items():
            reached[place] = max(offset, reached.get(place, 0))
        if line["step"] in ("persisted", "finished"):
            views["observed"] += 1
            views["wrong"] += line["state"] != digest(judge.after(reached))
            views["never_in_source"] += line["state"] not in judge.source_states
    return dict(views)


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


def _execute(captured: Capture, judge: Judge, run: Run) -> dict:
    options = run.options
    if run.case.kill_after:
        total = -(-sum(captured.target.values()) // options.group_size)
        kill_group = options.kill_group or (total + 1) // 2
        run.finish(run.start(kill_group), judge)
    elif run.case.rewind:
        run.finish(run.start(), judge)
        rewind(run.group, {place: end // 2 for place, end in captured.target.items()})
    run.finish(run.start(), judge)
    return run.judge(judge)


def run_cases(
    cases: Iterable[str], strategies: Iterable[str], options: Options, root: Path, jobs: int = 4
) -> list[dict]:
    """Each kind of capture is made once, and all of its consumers read the same log."""
    cases, strategies = list(cases), list(strategies)
    results = {}
    services.require_services()
    for kind in dict.fromkeys(CASES[case].capture for case in cases):
        here = [case for case in cases if CASES[case].capture == kind]
        live: list[tuple[Run, subprocess.Popen]] = []

        def start_live(name: str, directory: Path, here=here, live=live) -> None:
            for strategy in strategies if "healthy" in here else ():
                run = Run(name, directory, "healthy", strategy, options)
                live.append((run, run.start()))

        try:
            with services.exclusive_use():
                captured = capture(kind, options.seed, options.orders, root, start_live)
        except BaseException:
            for _, process in live:
                process.kill()
            raise
        try:
            judge = Judge(captured)
            path = captured.directory / "identities.json"
            path.write_text(json.dumps(study(captured.records), indent=2) + "\n")
            for run, process in live:
                run.finish(process, judge)
                results["healthy", run.strategy_name] = run.judge(judge)
            runs = [
                Run(captured.name, captured.directory, case, strategy, options)
                for case in here
                if case != "healthy"
                for strategy in strategies
            ]
            with ThreadPoolExecutor(jobs) as pool:
                done = pool.map(lambda run, c=captured, j=judge: _execute(c, j, run), runs)
                for run, result in zip(runs, done, strict=True):
                    results[run.case_name, run.strategy_name] = result
        finally:
            for _, process in live:
                process.kill()
            with services.exclusive_use():  # nobody stops Kafka Connect in the meantime
                release(captured.name)
        for (case, strategy), result in results.items():
            if case in here:
                result["evidence"] = str(captured.directory / "runs" / f"{case}--{strategy}")
    return [results[case, strategy] for case in cases for strategy in strategies]


def cases_of(scenario: str) -> tuple[str, ...]:
    return SCENARIOS[scenario]
