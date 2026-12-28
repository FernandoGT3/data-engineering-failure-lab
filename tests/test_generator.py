import hashlib
from itertools import groupby

import pytest

from failure_lab.generator import generate_batches


def test_same_seed_gives_identical_batches():
    assert generate_batches(7, 50, 4) == generate_batches(7, 50, 4)


def test_different_seeds_give_different_batches():
    assert generate_batches(7, 50, 4) != generate_batches(8, 50, 4)


def test_default_dataset_is_pinned():
    """Catches drift between Python versions or edits that silently change every experiment."""
    combined = "".join(b.content_sha256 for b in generate_batches(42, 20, 5))
    assert (
        hashlib.sha256(combined.encode()).hexdigest()
        == "49d98e3bd7102277db21f91fe902f38ee527d8540e7dbf233cb849089e1f7ea0"
    )


@pytest.mark.parametrize("seed", range(5))
def test_generated_events_respect_the_domain_rules(seed):
    batches = generate_batches(seed, 40, 6)
    events = [e for b in batches for e in b.events]

    assert len(batches) == 6
    assert all(b.events for b in batches)
    assert len({e.event_id for e in events}) == len(events)
    assert events == sorted(events, key=lambda e: e.occurred_at)
    by_order = sorted(events, key=lambda e: (e.order_id, e.sequence))
    for _, group in groupby(by_order, key=lambda e: e.order_id):
        history = list(group)
        assert [e.sequence for e in history] == list(range(1, len(history) + 1))
        assert history[0].event_type == "order_placed"
        assert {e.order_date for e in history} == {history[0].occurred_at.date()}
    assert any(e.event_type == "order_updated" for e in events)


@pytest.mark.parametrize(("orders", "batches"), [(3, 4), (3, 0)])
def test_impossible_sizes_are_rejected(orders, batches):
    with pytest.raises(ValueError, match="batches"):
        generate_batches(1, orders, batches)
