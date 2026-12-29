"""What the tables of the lab are called and consist of. It says nothing about what they contain.

The consumer and its sink know this, and never what the laboratory expects: see ``reference.py``.
"""

import hashlib

from failure_lab.validation import Relation, State

KEYS = {"orders": ("order_id",), "order_items": ("order_id", "line")}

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


def digest(state: State) -> dict[str, str]:
    """By relation. The same exactly when both have the same rows, the same number of times."""
    return {
        name: hashlib.sha256(repr(sorted(map(repr, state[name]))).encode()).hexdigest()[:16]
        for name in RELATIONS
    }
