"""What the table should contain, derived from the commands of the business.

Plain Python over ``Operation`` objects. It knows nothing of files, snapshots, catalogs or attempts.
No writer imports this module, and the rules of the business are written down a second time in
``writer.py``, so that a mistake there is not repeated here.
"""

from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from itertools import permutations

from failure_lab.lakehouse.workload import Operation
from failure_lab.validation import State


@dataclass(frozen=True)
class Outcome:
    """A state, and which commands had an effect on the way there."""

    state: State
    effects: dict[str, tuple[str, ...]]  # by operation, the orders that it really changed


def outcome(operations: Iterable[Operation]) -> Outcome:
    orders: dict[str, tuple] = {}
    effects = {}
    for operation in operations:
        touched = []
        for action in operation.actions:
            known = orders.get(action.order_id)
            changed = _changed(known, action.kind, action)
            if changed == known:
                continue
            touched.append(action.order_id)
            if changed is None:
                del orders[action.order_id]
            else:
                orders[action.order_id] = changed
        effects[operation.id] = tuple(touched)
    days: dict[date, tuple[int, int]] = {}
    for _, status, amount, day, _ in orders.values():
        if status == "paid":
            count, revenue = days.get(day, (0, 0))
            days[day] = (count + 1, revenue + amount)
    return Outcome(
        {
            "orders": list(orders.values()),
            "daily_revenue": [(day, *totals) for day, totals in days.items()],
        },
        effects,
    )


def _changed(known: tuple | None, kind: str, action) -> tuple | None:
    if kind in ("place", "register"):
        if known is not None:
            return known
        day = date.fromisoformat(action.order_date)
        status = "paid" if action.prepaid else "open"
        return (action.order_id, status, action.amount_cents, day, 1)
    if known is None or kind == "remove":
        return None
    order_id, status, amount, day, version = known
    if kind == "reprice":
        return (order_id, status, amount + action.amount_cents, day, version + 1)
    if status != "open":
        return known
    return (order_id, {"pay": "paid", "cancel": "cancelled"}[kind], amount, day, version + 1)


def expected_state(operations: Iterable[Operation]) -> State:
    return outcome(operations).state


def serial_outcomes(
    before: Sequence[Operation],
    concurrent: Sequence[Operation],
    in_order: Sequence[str] = (),
    precedence: Collection[tuple[str, str]] = (),
) -> list[Outcome]:
    """What may come out when operations meet: whatever some order of them, one by one, gives.

    Anything else means that one of them did not see, or destroyed, the work of another. Those of
    ``in_order`` come from one writer, which does them one after the other. ``precedence`` has pairs
    of which the first was over before the second began. An order has to respect that as well, or it
    explains the table with something that did not happen.
    """
    found = []
    for order in permutations(concurrent):
        known = [operation.id for operation in order if operation.id in in_order]
        place = {operation.id: n for n, operation in enumerate(order)}
        timely = all(place[a] < place[b] for a, b in precedence if a in place and b in place)
        if timely and known == [i for i in in_order if i in known]:
            found.append(outcome([*before, *order]))
    return found
