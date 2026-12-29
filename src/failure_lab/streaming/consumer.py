"""The consumer, a process of its own: ``python -m failure_lab.streaming.consumer <attempt.json>``.

It reads groups of records, writes their effects to the sink and confirms their offsets to Kafka.
The two commits are independent. No transaction covers both, and nothing here pretends otherwise.

It takes its partitions by itself instead of joining the group, so a restart does not wait for the
group to notice that the previous member is dead. Offsets are stored per group all the same.
Rebalancing is a subject of its own (F13).
"""

import json
import os
import signal
import sys
import time
from collections import deque
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, TopicPartition

from failure_lab.journal import Journal
from failure_lab.streaming.records import CONTROL_TOPICS, Partition, Record, decode
from failure_lab.streaming.reference import digest
from failure_lab.streaming.scenarios import (
    ACKNOWLEDGED,
    APPLIED,
    PERSISTED,
    RECEIVED,
    STRATEGIES,
    WRITING,
    start_positions,
)
from failure_lab.streaming.sink import Sink
from failure_lab.streaming.transactions import TransactionSink

SILENCE_SECONDS = 60  # without any record, while some are known to exist
EXIT_UNPROVEN = 4  # the log ended, and the sink knows that it does not have everything


def open_sink(path: Path, strategy_name: str, points: Path | None = None) -> Sink:
    strategy = STRATEGIES[strategy_name]
    if strategy.whole_transactions:
        return TransactionSink(path, strategy, points)
    return Sink(path, strategy)


class Reader:
    """Records of all partitions, in groups.

    When the end of the log is known, a group takes one record of each partition in turn. Groups are
    then the same in every run, and so is what a crash affects. The position in a partition always
    follows from what was received; nothing is assumed about the order between partitions.

    ``first`` are partitions to read to their end before any other. Kafka allows every order between
    partitions, so an experiment may choose one.
    """

    def __init__(
        self,
        consumer: Consumer,
        start: dict[Partition, int],
        target_file: Path,
        first: frozenset[Partition] = frozenset(),
    ) -> None:
        self._consumer = consumer
        self._target_file = target_file
        self._target: dict[Partition, int] | None = None
        self._waiting: dict[Partition, deque[Record]] = {place: deque() for place in start}
        self._turns = deque(sorted(start))
        self._first = first
        self.next_offsets = dict(start)  # of the first record that was not handed out
        consumer.assign([TopicPartition(*place, offset) for place, offset in start.items()])

    @property
    def target(self) -> dict[Partition, int] | None:
        """The end of the log, once somebody knows it. A consumer cannot find it out by waiting."""
        if self._target is None and self._target_file.exists():
            self._target = as_positions(json.loads(self._target_file.read_text()))
        return self._target

    def lag(self) -> int:
        return sum(self.target[place] - offset for place, offset in self.next_offsets.items())

    def next_group(self, size: int) -> list[Record]:
        """Up to ``size`` records, or none if the log ended."""
        group: list[Record] = []
        while len(group) < size:
            before = len(group)
            for _ in range(len(self._turns)):
                if len(group) == size:
                    break
                place = self._turns[0]
                self._turns.rotate(-1)
                if self.target and self.next_offsets[place] >= self.target[place]:
                    continue
                if place not in self._first and any(map(self._unfinished, self._first)):
                    continue
                if self.target:
                    self._wait_for(place)
                if self._waiting[place]:
                    record = self._waiting[place].popleft()
                    self.next_offsets[place] = record.offset + 1
                    group.append(record)
            if len(group) == before:
                if group or self.target:
                    break
                self._poll()  # the source is still running, and has nothing new
        return group

    def _unfinished(self, place: Partition) -> bool:
        return self.target is None or self.next_offsets[place] < self.target[place]

    def _wait_for(self, place: Partition) -> None:
        deadline = time.monotonic() + SILENCE_SECONDS
        while not self._waiting[place]:
            if time.monotonic() > deadline:
                raise TimeoutError(f"no record from {place} at {self.next_offsets[place]}")
            self._poll()

    def _poll(self) -> None:
        message = self._consumer.poll(0.2)
        if message is None:  # and not "if not message", which is also true for a tombstone
            return
        if message.error():
            raise KafkaException(message.error())
        record = decode(message)
        self._waiting[record.place].append(record)


def as_positions(rows: list) -> dict[Partition, int]:
    return {(topic, partition): offset for topic, partition, offset in rows}


def as_rows(positions: dict[Partition, int]) -> list:
    return [[*place, offset] for place, offset in sorted(positions.items())]


def consume(config: dict) -> int:
    strategy = STRATEGIES[config["strategy"]]
    journal = Journal(Path(config["journal"]), config["attempt"])
    target_file = Path(config["target"])
    sink = open_sink(Path(config["sink"]), config["strategy"], target_file.parent)
    consumer = Consumer(
        {
            "bootstrap.servers": config["bootstrap"],
            "group.id": config["group"],
            "enable.auto.commit": False,
            # A position that Kafka no longer has is an error, not a reason to skip what is between.
            "auto.offset.reset": "error",
        }
    )
    places = [tuple(place) for place in config["partitions"]]
    confirmed = {
        (p.topic, p.partition): p.offset
        for p in consumer.committed([TopicPartition(*place) for place in places], timeout=30)
        if p.offset >= 0
    }
    stored = sink.positions()
    start = start_positions(strategy, places, confirmed, stored)
    journal.append(
        {
            "step": "started",
            "pid": os.getpid(),
            "confirmed": as_rows(confirmed),
            "stored": as_rows(stored),
            "start": as_rows(start),
        }
    )
    for place, offset in start.items():
        begin, _ = consumer.get_watermark_offsets(TopicPartition(*place), timeout=30)
        if offset >= begin:
            continue
        lost = {"topic": place[0], "partition": place[1], "wanted": offset, "available": begin}
        if not config.get("skip_expired"):
            journal.append({"step": "records-expired", **lost})
            raise LookupError(f"Kafka deleted records that were not read yet: {lost}")
        # What "auto.offset.reset = earliest" does without a word.
        journal.append({"step": "records-skipped", **lost})
        start[place] = begin
    control = frozenset(place for place in places if place[0].rpartition(".")[2] in CONTROL_TOPICS)
    first = {"boundaries": control, "changes": frozenset(places) - control}
    reader = Reader(consumer, start, target_file, first.get(config.get("read_first"), frozenset()))

    def reached(step: str, group: int, **facts) -> None:
        journal.append({"step": step, "group": group, **facts})
        if config.get("kill_after") == step and group >= config["kill_group"]:
            journal.append({"step": "fault-injected", "group": group, "after": step})
            os.kill(os.getpid(), signal.SIGKILL)  # no cleanup, no handler, no goodbye to Kafka

    def write(group: int, records: list[Record]) -> None:
        def wrote() -> None:
            nonlocal effects
            effects += 1
            if effects == 1:
                reached(WRITING, group)

        effects = 0
        sink.begin()
        outcomes = sink.write(records, wrote)
        reached(APPLIED, group, outcomes=outcomes)
        sink.commit()
        reached(
            PERSISTED,
            group,
            state=digest(sink.state()),
            held=sink.held(),
            published=getattr(sink, "just_published", None),
        )

    def acknowledge(group: int) -> None:
        wanted = [TopicPartition(*place, offset) for place, offset in reader.next_offsets.items()]
        answer = consumer.commit(offsets=wanted, asynchronous=False)
        for partition in answer:
            if partition.error:
                raise KafkaException(partition.error)
        reached(
            ACKNOWLEDGED,
            group,
            offsets=as_rows({(p.topic, p.partition): p.offset for p in answer}),
        )

    number = 0
    while records := reader.next_group(config["group_size"]):
        number += 1
        reached(
            RECEIVED,
            number,
            offsets=[[*r.place, r.offset] for r in records],
            next=as_rows(reader.next_offsets),
        )
        if strategy.acknowledge_first:
            acknowledge(number)
            write(number, records)
        else:
            write(number, records)
            acknowledge(number)
    unproven = sink.unproven()
    journal.append(
        {
            "step": "finished",
            "groups": number,
            "lag": reader.lag(),
            "state": digest(sink.state()),
            "unproven": unproven,
        }
    )
    consumer.close()
    sink.close()
    return EXIT_UNPROVEN if unproven else 0


if __name__ == "__main__":
    sys.exit(consume(json.loads(Path(sys.argv[1]).read_text())))
