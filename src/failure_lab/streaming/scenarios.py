"""Strategies, faults and hypotheses. The hypotheses were committed before the first experiment.

Those of F09 to F11 were written after looking at what Debezium sends, without any consumer, and
before the strategies that they are about.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field

# The steps of a consumer for each group of records. Their order is what a strategy decides.
RECEIVED, WRITING, APPLIED, PERSISTED, ACKNOWLEDGED = STEPS = (
    "received",  # records are in memory, nothing else happened
    "writing",  # the first effect of the group is written, in a transaction that is still open
    "applied",  # effects are written in a DuckDB transaction that is still open
    "persisted",  # the DuckDB transaction is committed
    "acknowledged",  # Kafka has confirmed the offset of the group
)


GROUP_SIZE = 10  # records per transaction of the sink


@dataclass(frozen=True)
class Options:
    """The defaults are the documented experiments, the main matrix."""

    seed: int = 42
    orders: int = 20
    group_size: int = GROUP_SIZE
    kill_group: int | None = None  # the middle one by default


@dataclass(frozen=True)
class Strategy:
    """All strategies apply the same effects with the same code. They differ in what follows."""

    description: str
    acknowledge_first: bool = False
    position_in_sink: bool = False  # the next offset is committed together with the effects
    source_identity: bool = False  # a change of an entity is applied once, whatever its offset
    whole_transactions: bool = False  # effects of a source transaction appear together or not
    commit_order: bool = False  # and never before those of a transaction that committed earlier
    tombstone_deletes: bool = False  # a tombstone is taken for a delete
    position_in_row: bool = False  # what is known about an entity is deleted together with it


STRATEGIES = {
    "commit-first": Strategy("Confirms the offset, then writes", acknowledge_first=True),
    "persist-first": Strategy("Writes, then confirms the offset"),
    "checkpoint": Strategy(
        "Writes the effects and the next offset in one transaction", position_in_sink=True
    ),
    "resilient": Strategy(
        "Like checkpoint, and recognizes changes by their position in the source",
        position_in_sink=True,
        source_identity=True,
    ),
    "complete": Strategy(
        "Holds changes back until their source transaction is complete, then writes it as a whole",
        position_in_sink=True,
        whole_transactions=True,
    ),
    "ordered": Strategy(
        "Like complete, and writes transactions in the order in which the source committed them",
        position_in_sink=True,
        whole_transactions=True,
        commit_order=True,
    ),
    # Two common variants of resilient. They are only of interest where rows are deleted.
    "tombstone-deletes": Strategy(
        "Like resilient, and also deletes on a tombstone, which has no position to recognize it by",
        position_in_sink=True,
        source_identity=True,
        tombstone_deletes=True,
    ),
    "position-in-row": Strategy(
        "Like resilient, but keeps the position of an entity in its row, which a delete removes",
        position_in_sink=True,
        source_identity=True,
        position_in_row=True,
    ),
}
RECORDS = ("commit-first", "persist-first", "checkpoint", "resilient")
TRANSACTIONS = ("complete", "ordered")
MAIN = RECORDS + TRANSACTIONS
VARIANTS = ("tombstone-deletes", "position-in-row")


def start_positions(strategy: Strategy, places: list, confirmed: dict, stored: dict) -> dict:
    """Where a consumer begins, given the offsets confirmed to Kafka and those stored in the sink.

    The group may be behind the sink, after a crash or because somebody moved it. Then the records
    are read again, and the sink recognizes them. It must never begin after what the sink has: that
    is how records get lost.
    """
    start = {place: confirmed.get(place, stored.get(place, 0)) for place in places}
    if strategy.position_in_sink:
        start = {place: min(offset, stored.get(place, 0)) for place, offset in start.items()}
    return start


@dataclass(frozen=True)
class Case:
    incident: str | None
    description: str
    correct: frozenset[str]  # hypothesis: strategies whose final state equals the source
    # Hypothesis: strategies that stop short, say so, and leave a state that the source once had
    # (ordered) or whole transactions (complete).
    unproven: frozenset[str] = frozenset()
    # Hypotheses that the experiments refuted, with what happens instead. They stay as they were.
    refuted: Mapping[str, str] = field(default_factory=dict)
    strategies: tuple[str, ...] = MAIN
    capture: str = "steady"
    kill_after: str | None = None
    rewind: bool = False
    expire: bool = False  # Kafka deletes records while the consumer is down
    read_first: str | None = None  # "boundaries" or "changes", to the end, before the others
    history: bool = True  # whether the sink can know every change. After a snapshot it cannot.

    def documented(self, strategy: str) -> str:
        return self.refuted.get(strategy) or self.expected(strategy)

    def expected(self, strategy: str) -> str:
        if strategy in self.unproven:
            return "unproven"
        return "right" if strategy in self.correct else "wrong"


_ALL = frozenset(STRATEGIES)
_WHOLE = frozenset(TRANSACTIONS)
_POSITION = _ALL - {"commit-first", "persist-first"}

# A snapshot cannot be placed among transactions without their order. "complete" notices, and stops.
_NO_ORDER = {"complete": "unproven"}

# Unless a case expects "unproven", its runs end with exit code 0 and no lag. That is the point: it
# proves nothing. For the transactions of the source, every case also has these hypotheses:
#   * ordered never shows a state that the source did not have,
#   * complete never shows a part of a transaction, but does show states that never existed.
CASES = {
    "healthy": Case(None, "Consumes while the source is changing", _ALL),
    "crash-received": Case("F07", "Killed with records in memory", _ALL, kill_after=RECEIVED),
    "crash-applied": Case(
        "F07",
        "Killed before the sink commits",
        _POSITION | {"persist-first"},
        kill_after=APPLIED,
    ),
    "crash-persisted": Case(
        "F07",
        "Killed right after the sink commits",
        _POSITION | {"commit-first"},
        kill_after=PERSISTED,
    ),
    "crash-acknowledged": Case(
        "F07",
        "Killed right after Kafka confirms the offset",
        _POSITION | {"persist-first"},
        kill_after=ACKNOWLEDGED,
    ),
    "rewind": Case("F08", "The offsets of the group are moved back", _POSITION, rewind=True),
    "reemission": Case(
        "F08",
        "Debezium sends changes again, at new offsets",
        _WHOLE | {"resilient"},
        capture="reemitted",
    ),
    "crash-writing": Case(
        "F09",
        "Killed between two effects of one group",
        _POSITION | {"persist-first"},
        kill_after=WRITING,
    ),
    "boundaries-first": Case(
        "F09",
        "BEGIN and END of every transaction arrive before any change",
        _WHOLE,
        strategies=TRANSACTIONS,
        read_first="boundaries",
    ),
    "boundaries-last": Case(
        "F09",
        "Every change arrives before any BEGIN or END",
        _WHOLE,
        strategies=TRANSACTIONS,
        read_first="changes",
    ),
    "expired-records": Case(
        "F09",
        "Kafka deletes records that a stopped consumer had not read yet",
        frozenset(),
        unproven=_WHOLE,
        capture="expiring",
        kill_after=PERSISTED,
        expire=True,
    ),
    "lifecycle": Case(
        "F10",
        "Rows are deleted, written again and given another key",
        _ALL,
        strategies=MAIN + VARIANTS,
        capture="lifecycle",
    ),
    "lifecycle-reemission": Case(
        "F10",
        "The same, and Debezium sends changes and tombstones again",
        _WHOLE | {"resilient"},
        strategies=MAIN + VARIANTS,
        capture="lifecycle-reemitted",
    ),
    "snapshot": Case(
        "F11",
        "The source changes while its first snapshot is read",
        _ALL,
        capture="snapshot",
        refuted=_NO_ORDER,
        history=False,
    ),
    "snapshot-interrupted": Case(
        "F11",
        "Kafka Connect dies during the snapshot, and takes another one",
        _WHOLE,
        capture="snapshot-interrupted",
        refuted=_NO_ORDER,
        history=False,
    ),
    "snapshot-repeated": Case(
        "F11",
        "Kafka Connect dies after the snapshot, before it saved a position, and takes another one",
        _WHOLE,
        capture="snapshot-repeated",
        refuted=_NO_ORDER,
        history=False,
    ),
}
INCIDENTS = {
    "F07": "consumer-crash",
    "F08": "cdc-replay",
    "F09": "source-transactions",
    "F10": "deletes",
    "F11": "snapshot",
}
SCENARIOS = {"healthy": ("healthy",)} | {
    scenario: tuple(name for name, case in CASES.items() if case.incident == incident)
    for incident, scenario in INCIDENTS.items()
}
CELLS = [(name, strategy) for name, case in CASES.items() for strategy in case.strategies]
