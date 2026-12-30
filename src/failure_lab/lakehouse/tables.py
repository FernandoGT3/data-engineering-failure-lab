"""What the table of this lab is called and consists of. It does not say what it should contain."""

import hashlib

from failure_lab.validation import Relation, State

NAMESPACE, TABLE = "lab", "orders"

RELATIONS = {
    "orders": Relation(
        ("order_id", "status", "amount_cents", "order_date", "version"), key=("order_id",)
    ),
    # Paid orders, as a report on the table would add them up. An order that is there twice counts
    # twice, because a report cannot know better.
    "daily_revenue": Relation(("order_date", "paid_orders", "revenue_cents"), key=("order_date",)),
}


def digest(state: State) -> str:
    """The same exactly when both have the same rows, the same number of times."""
    rows = {name: sorted(map(repr, state[name])) for name in RELATIONS}
    return hashlib.sha256(repr(rows).encode()).hexdigest()[:16]
