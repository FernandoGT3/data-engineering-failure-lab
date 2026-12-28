"""F06: a wrong configuration of a real dbt model, deployed for a while and then corrected.

Both strategies that update ``orders`` incrementally identify the rows to replace by ``order_id``.
These regressions change that key, and nothing else, in the model that dbt actually runs. The SQL of
the model stays correct, and so does every batch it computes.
"""

from dataclasses import dataclass

# What dbt is told instead of unique_key='order_id' with the merge strategy.
UPDATE_KEYS = {
    # Too narrow: every new event of an order looks like a new order.
    "last-event": {"orders_update_key": "last_event_id"},
    # Too broad: an order overwrites whatever other orders were placed on the same day.
    "order-date-merge": {"orders_update_key": "order_date"},
    # Too broad, the other way: the day is deleted, and only this delivery's orders are put back.
    "order-date-replace": {
        "orders_update_key": "order_date",
        "orders_update_strategy": "delete+insert",
    },
}


@dataclass(frozen=True)
class Regression:
    update_key: str
    from_delivery: int  # the first delivery processed after the faulty deployment

    def __post_init__(self) -> None:
        if self.update_key not in UPDATE_KEYS:
            raise ValueError(f"unknown update key: {self.update_key}")

    def affects(self, delivery_seq: int) -> bool:
        return delivery_seq >= self.from_delivery
