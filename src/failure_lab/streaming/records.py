"""What a record of Debezium says, as delivered by Kafka."""

import json
from dataclasses import dataclass
from datetime import date, timedelta

from failure_lab.streaming.workload import KEYS

Partition = tuple[str, int]  # topic and number
BOUNDARIES, NOTIFICATIONS = CONTROL_TOPICS = ("transaction", "notifications")


@dataclass(frozen=True)
class Record:
    topic: str
    partition: int
    offset: int
    key: dict | None
    value: dict | None  # None is a tombstone, which carries the key and nothing about its origin

    @property
    def table(self) -> str:
        """Or the name of a control topic."""
        return self.topic.rpartition(".")[2]

    @property
    def place(self) -> Partition:
        return (self.topic, self.partition)

    @property
    def lsn(self) -> int:
        """Position in the log of PostgreSQL. Rows written by one ``COPY`` share it."""
        return self.value["source"]["lsn"]


def decode(message) -> Record:
    """From a message of confluent-kafka. A tombstone is falsy there: use ``is None``."""
    key, value = message.key(), message.value()
    return Record(
        message.topic(),
        message.partition(),
        message.offset(),
        json.loads(key) if key else None,
        json.loads(value) if value else None,
    )


def to_date(days: int) -> date:
    """Debezium sends a ``date`` as days since 1970."""
    return date(1970, 1, 1) + timedelta(days=days)


def change_identity(record: Record) -> tuple | None:
    """The identity given by the application, for the laboratory only. A tombstone has none."""
    if record.value is None:
        return None
    row = record.value["after"] or record.value["before"]
    key = (row[column] for column in KEYS[record.table])
    return (record.table, *key, record.value["op"] == "d", row["version"])
