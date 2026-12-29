"""What the sink should contain, derived from the changes that the application meant to make.

Plain Python over ``Change`` objects. It knows nothing of records, offsets, positions or repetition,
and shares no code with the sink. ``capture.py`` also compares it with the tables of PostgreSQL.
"""

import hashlib
from collections.abc import Iterable

from failure_lab.streaming.workload import Change
from failure_lab.validation import Relation, State

RELATIONS = {
    # The state of the source, table by table.
    "orders": Relation(
        ("order_id", "status", "amount_cents", "order_date", "version"), key=("order_id",)
    ),
    "order_items": Relation(
        ("order_id", "line", "sku", "quantity", "unit_price_cents", "version"),
        key=("order_id", "line"),
    ),
    # Every change of an order, once.
    "order_changes": Relation(
        ("order_id", "version", "op", "status", "amount_cents"), key=("order_id", "version", "op")
    ),
    # Paid orders that still exist.
    "daily_revenue": Relation(("order_date", "paid_orders", "revenue_cents"), key=("order_date",)),
}


CURRENT = ("orders", "order_items", "daily_revenue")  # what does not need every past change


def expected_state(changes: Iterable[Change]) -> State:
    tables: dict[str, dict[tuple, dict]] = {"orders": {}, "order_items": {}}
    history = []
    for change in changes:
        if change.after is None:
            # Absent only if a part of the changes is given, as when judging a sink half way.
            tables[change.table].pop(change.key, None)
        else:
            tables[change.table][change.key] = change.after
        if change.table == "orders":
            row = change.row
            history.append(
                (row["order_id"], row["version"], change.op, row["status"], row["amount_cents"])
            )
    days: dict = {}
    for order in tables["orders"].values():
        if order["status"] == "paid":
            count, revenue = days.get(order["order_date"], (0, 0))
            days[order["order_date"]] = (count + 1, revenue + order["amount_cents"])
    return {
        **{
            name: [tuple(row[c] for c in RELATIONS[name].columns) for row in rows.values()]
            for name, rows in tables.items()
        },
        "order_changes": history,
        "daily_revenue": [(day, *totals) for day, totals in days.items()],
    }


def digest(state: State) -> dict[str, str]:
    """By relation. The same exactly when both have the same rows, the same number of times."""
    return {
        name: hashlib.sha256(repr(sorted(map(repr, state[name]))).encode()).hexdigest()[:16]
        for name in RELATIONS
    }
