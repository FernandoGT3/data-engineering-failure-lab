import csv
from dataclasses import replace
from datetime import date

import pytest

from failure_lab.domain import Batch
from failure_lab.fixtures import ORDERS_SMALL
from failure_lab.oracle import derive_ground_truth


def _read(name):
    with (ORDERS_SMALL / name).open(newline="") as handle:
        return list(csv.DictReader(handle))


def test_oracle_matches_the_hand_written_expectation(fixture_batches):
    truth = derive_ground_truth(fixture_batches)

    assert sorted(truth["orders"]) == [
        (
            r["order_id"],
            r["status"],
            int(r["last_sequence"]),
            r["last_event_id"],
            date.fromisoformat(r["order_date"]),
            int(r["amount_cents"]),
            r["has_conflict"] == "true",
        )
        for r in _read("expected_orders.csv")
    ]
    assert sorted(truth["daily_revenue"]) == [
        (
            date.fromisoformat(r["order_date"]),
            int(r["orders_count"]),
            int(r["paid_orders"]),
            int(r["cancelled_orders"]),
            int(r["revenue_cents"]),
        )
        for r in _read("expected_daily_revenue.csv")
    ]


def test_oracle_does_not_depend_on_arrival_order(fixture_batches):
    forward = derive_ground_truth(fixture_batches)
    backward = derive_ground_truth(fixture_batches[::-1])
    assert {k: sorted(v) for k, v in forward.items()} == {k: sorted(v) for k, v in backward.items()}


def test_oracle_refuses_ambiguous_sources(fixture_batches, events):
    repeated = Batch("batch-x", (events["evt-001"],))
    with pytest.raises(ValueError, match="event_id"):
        derive_ground_truth([*fixture_batches, repeated])

    same_sequence = Batch("batch-x", (replace(events["evt-001"], event_id="evt-new"),))
    with pytest.raises(ValueError, match="sequence"):
        derive_ground_truth([*fixture_batches, same_sequence])
