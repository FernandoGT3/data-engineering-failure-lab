"""Compares a materialized state with the ground truth, row by row, as multisets."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path

from failure_lab.database import connect
from failure_lab.domain import EVENT_COLUMNS

# A state maps each relation name to its rows, in the column order declared below.
State = dict[str, list[tuple]]


@dataclass(frozen=True)
class Relation:
    columns: tuple[str, ...]
    key: tuple[str, ...]


RELATIONS = {
    "order_events": Relation(EVENT_COLUMNS, key=("event_id",)),
    "orders": Relation(
        (
            "order_id",
            "status",
            "last_sequence",
            "last_event_id",
            "order_date",
            "amount_cents",
            "has_conflict",
        ),
        key=("order_id",),
    ),
    "daily_revenue": Relation(
        ("order_date", "orders_count", "paid_orders", "cancelled_orders", "revenue_cents"),
        key=("order_date",),
    ),
    "quarantined_events": Relation(EVENT_COLUMNS, key=("event_id",)),
}


@dataclass(frozen=True)
class Divergence:
    relation: str
    kind: str  # missing | unexpected | wrong_multiplicity | wrong_content
    key: tuple
    expected: list[tuple]
    observed: list[tuple]


def read_state(database: Path, schema: str) -> State:
    """Read every relation of a schema. A relation that does not exist has no rows."""
    with connect(database) as connection:
        present = {
            name
            for (name,) in connection.execute(
                "select table_name from information_schema.tables where table_schema = ?",
                [schema],
            ).fetchall()
        }
        return {
            name: connection.execute(
                f"select {', '.join(relation.columns)} from {schema}.{name} order by all"
            ).fetchall()
            if name in present
            else []
            for name, relation in RELATIONS.items()
        }


def summarize(state: State) -> dict:
    revenue = RELATIONS["daily_revenue"].columns.index("revenue_cents")
    return {
        "rows": {name: len(rows) for name, rows in state.items()},
        "revenue_cents": sum(row[revenue] for row in state["daily_revenue"]),
    }


def compare_states(
    expected: State, observed: State, relations: dict[str, Relation] = RELATIONS
) -> list[Divergence]:
    return [
        divergence
        for name, relation in relations.items()
        for divergence in _compare_relation(name, relation, expected[name], observed[name])
    ]


def _compare_relation(
    name: str, relation: Relation, expected: list[tuple], observed: list[tuple]
) -> list[Divergence]:
    expected_by_key = _group_by_key(relation, expected)
    observed_by_key = _group_by_key(relation, observed)
    divergences = []
    for key in sorted(expected_by_key.keys() | observed_by_key.keys(), key=str):
        wanted, found = expected_by_key.get(key, []), observed_by_key.get(key, [])
        if Counter(wanted) == Counter(found):
            continue
        if not found:
            kind = "missing"
        elif not wanted:
            kind = "unexpected"
        elif set(wanted) == set(found):
            kind = "wrong_multiplicity"
        else:
            kind = "wrong_content"
        divergences.append(Divergence(name, kind, key, wanted, found))
    return divergences


def _group_by_key(relation: Relation, rows: list[tuple]) -> dict[tuple, list[tuple]]:
    positions = [relation.columns.index(column) for column in relation.key]
    groups = defaultdict(list)
    for row in rows:
        groups[tuple(row[p] for p in positions)].append(row)
    return groups
