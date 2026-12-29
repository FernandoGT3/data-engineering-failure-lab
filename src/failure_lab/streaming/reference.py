"""What the sink should contain, derived from the changes that the application meant to make.

Plain Python over ``Change`` objects. It knows nothing of records, offsets, positions or repetition,
and shares nothing with the sink but the names of the columns. No consumer imports this module.
``capture.py`` also compares it with the tables of PostgreSQL.
"""

from collections.abc import Iterable

from failure_lab.streaming.tables import RELATIONS
from failure_lab.streaming.workload import Change
from failure_lab.validation import State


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
