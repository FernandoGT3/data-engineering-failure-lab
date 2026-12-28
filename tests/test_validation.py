from dataclasses import astuple, replace

import pytest

from failure_lab.oracle import derive_ground_truth
from failure_lab.validation import compare_states


@pytest.fixture
def truth(fixture_batches):
    return derive_ground_truth(fixture_batches)


def _kinds(expected, observed):
    return [(d.relation, d.kind, d.key) for d in compare_states(expected, observed)]


def test_equal_states_have_no_divergence_whatever_the_row_order(truth):
    assert compare_states(truth, {name: rows[::-1] for name, rows in truth.items()}) == []


def test_wrong_value_is_detected_even_though_row_counts_match(truth, events):
    tampered = astuple(replace(events["evt-001"], amount_cents=1))
    observed = truth | {"order_events": [tampered, *truth["order_events"][1:]]}
    assert _kinds(truth, observed) == [("order_events", "wrong_content", ("evt-001",))]


def test_swapped_identity_is_detected_even_though_row_counts_match(truth, events):
    renamed = astuple(replace(events["evt-001"], event_id="evt-999"))
    observed = truth | {"order_events": [renamed, *truth["order_events"][1:]]}
    assert _kinds(truth, observed) == [
        ("order_events", "missing", ("evt-001",)),
        ("order_events", "unexpected", ("evt-999",)),
    ]


def test_duplicate_is_reported_as_multiplicity(truth):
    observed = truth | {"orders": [*truth["orders"], truth["orders"][0]]}
    assert _kinds(truth, observed) == [("orders", "wrong_multiplicity", ("ord-A",))]


def test_unexpected_quarantine_is_a_divergence(truth, events):
    observed = truth | {"quarantined_events": [astuple(events["evt-001"])]}
    assert _kinds(truth, observed) == [("quarantined_events", "unexpected", ("evt-001",))]
