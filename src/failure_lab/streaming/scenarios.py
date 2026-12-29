"""Strategies, faults and hypotheses. The hypotheses were committed before the first experiment."""

from dataclasses import dataclass

# The steps of a consumer for each group of records. Their order is what a strategy decides.
RECEIVED, APPLIED, PERSISTED, ACKNOWLEDGED = STEPS = (
    "received",  # records are in memory, nothing else happened
    "applied",  # effects are written in a DuckDB transaction that is still open
    "persisted",  # the DuckDB transaction is committed
    "acknowledged",  # Kafka has confirmed the offset of the group
)


@dataclass(frozen=True)
class Strategy:
    """All strategies apply the same effects with the same code. They differ in these three."""

    description: str
    acknowledge_first: bool = False
    position_in_sink: bool = False  # the next offset is committed together with the effects
    source_identity: bool = False  # a change of an entity is applied once, whatever its offset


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
}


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
    capture: str = "steady"  # or "reemitted": Kafka Connect is killed while it captures
    kill_after: str | None = None
    rewind: bool = False


_ALL = frozenset(STRATEGIES)
_POSITION = frozenset({"checkpoint", "resilient"})

# Every run is expected to end with exit code 0 and no lag. That is the point: it proves nothing.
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
        frozenset({"resilient"}),
        capture="reemitted",
    ),
}
SCENARIOS = {
    "healthy": ("healthy",),
    "consumer-crash": tuple(name for name, case in CASES.items() if case.incident == "F07"),
    "cdc-replay": tuple(name for name, case in CASES.items() if case.incident == "F08"),
}
