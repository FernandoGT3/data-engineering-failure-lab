"""F06: every batch is computed correctly, and the table it is merged into becomes wrong."""

import pytest

from failure_lab import transform
from failure_lab.faults import deliver_in_order
from failure_lab.generator import generate_batches
from failure_lab.journal import read_journal
from failure_lab.pipeline import run_pipeline
from failure_lab.regression import UPDATE_KEYS, Regression
from failure_lab.runner import ExperimentConfig, run_experiment
from failure_lab.transform import StateRejected, run_dbt
from failure_lab.validation import read_state

UNIQUE = "unique(orders.order_id)"
LATEST = "holds_latest_sequence(orders)"
COVERS = "covers_every_order(orders)"


def _run(tmp_path, strategy, key, **options):
    config = ExperimentConfig("wrong-update-key", strategy, update_key=key, **options)
    record = run_experiment(config, tmp_path)
    return record, tmp_path / "runs" / record["run_id"]


@pytest.mark.parametrize(
    ("key", "constraints", "materialized_state"),
    [
        ("last-event", [UNIQUE], [LATEST]),
        ("order-date-merge", [UNIQUE], [COVERS]),
        # Every row that is there is right. Only a comparison with another table shows the absences.
        ("order-date-replace", [], [COVERS]),
    ],
)
def test_which_kind_of_test_notices_which_key(tmp_path, key, constraints, materialized_state):
    record, _ = _run(tmp_path, "arrival-order", key)
    detection = record["detection"]
    assert record["containment"] == "exposed"
    assert record["integrity_status"] == "violated"  # correcting the key repairs nothing
    assert detection["dbt_unit_tests"] == "passed"  # the transformation was never the problem
    assert detection["pipeline"] == []
    assert detection["conventional_dbt_tests"].get("after regression", []) == constraints
    assert detection["domain_dbt_tests"].get("after regression", []) == materialized_state


def test_the_wrong_key_loses_repeats_and_mixes_up_orders(tmp_path):
    seen = {k: _run(tmp_path, "arrival-order", k)[0]["observations"][0] for k in UPDATE_KEYS}
    orders = {key: o["visible"]["rows"]["orders"] for key, o in seen.items()}
    assert orders["last-event"] > 19  # superseded states of an order stay next to its last one
    assert orders["order-date-replace"] < 19
    # An update applied to other orders: they disappear, and their rows repeat the updated one.
    mixed = seen["order-date-merge"]["divergence_counts"]
    assert {"orders.missing", "orders.wrong_multiplicity"} <= set(mixed)


@pytest.mark.parametrize("key", UPDATE_KEYS)
def test_the_resilient_strategy_stops_and_then_rebuilds(tmp_path, key):
    record, run_dir = _run(tmp_path, "resilient", key)
    journal = read_journal(run_dir / "journal.jsonl")
    assert (record["integrity_status"], record["containment"]) == ("conformant", "contained")
    assert [a["outcome"] for a in record["attempts"]] == ["failed", "completed"]
    regression = record["observations"][0]
    assert regression["consistent"] and regression["deliveries_behind"] == 1
    assert regression["dbt_unit_tests"] == [
        {
            "test": "resilient_orders_computes_the_latest_state_of_each_delivered_order",
            "status": "pass",
        }
    ]
    rebuilt = [e["delivery_seq"] for e in journal if e.get("rebuilt")]
    rejected = [e["delivery_seq"] for e in journal if e["step"] == "state-rejected"]
    assert rebuilt == rejected == [3]
    generations = [e["generation"] for e in journal if e["step"] == "published"]
    assert generations == [1, 2, 3, 4, 5]


def test_the_baseline_has_no_update_key_to_get_wrong(tmp_path):
    record, _ = _run(tmp_path, "baseline", "order-date-replace")
    assert record["integrity_status"] == "conformant"
    assert record["containment"] == "contained"


def test_correcting_the_key_without_rebuilding_is_not_enough(tmp_path):
    deliveries = deliver_in_order(generate_batches(42, 20, 5))
    regression = Regression("order-date-replace", 3)
    with pytest.raises(StateRejected) as error:
        run_pipeline(tmp_path, "resilient", deliveries, [], regression=regression)
    assert error.value.tests == [COVERS]
    # The right key again, and the same delivery: the orders that were lost are not part of it.
    with pytest.raises(StateRejected):
        run_dbt(tmp_path / "lab.duckdb", "resilient", 3, tmp_path / "dbt")
    # The event history is not affected by --full-refresh, so there is something to rebuild from.
    run_dbt(tmp_path / "lab.duckdb", "resilient", 3, tmp_path / "dbt", rebuild=True)
    state = read_state(tmp_path / "lab.duckdb", "resilient")
    assert len(state["order_events"]) == sum(len(d.batch.events) for d in deliveries[:3])


def test_without_the_reconciliation_the_gate_would_have_let_it_through(tmp_path, monkeypatch):
    """The gate as it was before this incident was studied: a gap that phase 4 found and closed."""
    monkeypatch.setattr(
        transform,
        "_DATA_TESTS",
        ("--exclude-resource-type", "unit_test", "--exclude", "test_name:covers_every_order"),
    )
    record, _ = _run(tmp_path, "resilient", "order-date-replace")
    assert record["containment"] == "exposed"
    assert record["integrity_status"] == "violated"
    assert record["detection"]["pipeline"] == []


def test_the_damage_can_disappear_before_anybody_looks(tmp_path):
    record, _ = _run(tmp_path, "arrival-order", "order-date-replace", seed=255)
    during, after = record["observations"]
    assert during["divergence_counts"]["orders.missing"] == 2
    assert after["consistent"] and record["integrity_status"] == "conformant"
    assert record["containment"] == "exposed"
    # Nobody repaired it: the lost orders happened to be updated by the last delivery.
    assert all(t["status"] == "pass" for t in after["dbt_tests"])
    assert record["expected_integrity_status"] == "violated"  # so the hypothesis is refuted


def test_a_small_dataset_can_approve_a_wrong_key(tmp_path):
    record, _ = _run(tmp_path, "arrival-order", "order-date-replace", source="fixture")
    assert record["expected_integrity_status"] == record["integrity_status"] == "conformant"
    assert record["containment"] == "contained"


def test_invalid_requests_are_refused(tmp_path):
    with pytest.raises(ValueError, match="unknown update key"):
        Regression("nonsense", 1)
    for position in (0, 5):
        with pytest.raises(ValueError, match="regression from must be between 1 and 4"):
            _run(tmp_path, "resilient", "last-event", regression_from=position)
