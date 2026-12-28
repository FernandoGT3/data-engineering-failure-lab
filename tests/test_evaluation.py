"""Detection, metrics and the cross-incident matrix."""

import json

import pytest

from failure_lab import evaluation
from failure_lab.cli import main
from failure_lab.faults import DAMAGES
from failure_lab.interruption import FAIL_POINTS
from failure_lab.metrics import detection
from failure_lab.runner import ExperimentConfig, run_experiment

DUPLICATES = ["unique(order_events.event_id)", "unique(orders.order_id)"]


@pytest.mark.parametrize(
    ("scenario", "strategy", "options", "conventional", "domain"),
    [
        ("healthy", "baseline", {}, {}, {}),
        ("duplicate-batch", "baseline", {}, {"final": DUPLICATES}, {}),
        (
            "late-events",
            "arrival-order",
            {},
            {},
            {
                "before late batch": ["has_contiguous_sequences(order_events)"],
                "after late batch": ["holds_latest_sequence(orders)"],
            },
        ),
        (
            "partial-write",
            "baseline",
            {"fail_point": "after-bronze"},
            {},
            {
                "after interruption": ["contains_every_bronze_event(order_events)"],
                "after recovery": ["has_contiguous_sequences(order_events)"],
            },
        ),
        (
            "partial-write",
            "baseline",
            {"fail_point": "after-silver"},
            {},
            {"after interruption": ["matches_orders(daily_revenue)"]},
        ),
        # No dbt test notices a wrong amount. They only notice the duplicates that the resend adds.
        ("partial-delivery", "baseline", {"damage": "altered"}, {"after resend": DUPLICATES}, {}),
    ],
)
def test_which_dbt_tests_notice_each_incident_and_when(
    tmp_path, scenario, strategy, options, conventional, domain
):
    config = ExperimentConfig(scenario, strategy, source="fixture", **options)
    record = run_experiment(config, tmp_path)
    assert record["execution_status"] == "succeeded"
    assert record["detection"]["conventional_dbt_tests"] == conventional
    assert record["detection"]["domain_dbt_tests"] == domain
    assert all(len(o["dbt_tests"]) == 16 for o in record["observations"])


def test_the_resilient_pipeline_reports_what_it_noticed(tmp_path):
    config = ExperimentConfig("partial-delivery", "resilient", source="fixture")
    record = run_experiment(config, tmp_path)
    assert record["detection"]["pipeline"] == [
        "delivery rejected",
        "warning from has_contiguous_sequences",
    ]
    metrics = record["metrics"]
    assert metrics["deliveries_received"] == 4
    assert metrics["deliveries_refused"] == 1
    assert metrics["publications"] == 2
    assert metrics["publications_withheld"] >= 1
    assert 0 < metrics["detection_seconds"] < metrics["total_seconds"]
    assert 0 < metrics["recovery_seconds"] < metrics["total_seconds"]


def test_a_test_is_attributed_to_the_first_moment_it_failed():
    def seen(label, *names):
        tests = [{"test": n, "kind": "conventional", "status": "fail"} for n in names]
        return {"label": label, "dbt_tests": tests}

    result = detection([], [], [seen("early", "a"), seen("late", "a", "b")])
    assert result["conventional_dbt_tests"] == {"early": ["a"], "late": ["b"]}


def test_the_matrix_covers_every_variant_of_every_incident():
    planned = evaluation.cases(last_delivery=3)
    assert {name for name, _ in planned} == set(evaluation.SCENARIOS)
    assert {o["damage"] for _, o in planned if "damage" in o} == set(DAMAGES)
    assert {o["fail_point"] for _, o in planned if "fail_point" in o} == set(FAIL_POINTS)


def test_evaluate_saves_a_table_and_reports_the_hypotheses(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        evaluation, "cases", lambda last_delivery: [("healthy", {}), ("duplicate-batch", {})]
    )
    options = ["--source", "fixture", "--artifacts-dir", str(tmp_path), "--jobs", "2"]
    assert main(["evaluate", *options]) == 0
    assert "4 experiments, 4 as hypothesised" in capsys.readouterr().out

    (directory,) = (tmp_path / "evaluations").iterdir()
    rows = json.loads((directory / "evaluation.json").read_text())
    assert [(r["strategy"], r["final state"]) for r in rows] == [
        ("baseline", "conformant"),
        ("resilient", "conformant"),
        ("baseline", "violated"),
        ("resilient", "conformant"),
    ]
    assert len({r["run_id"] for r in rows}) == 4
    assert (directory / "evaluation.md").read_text().count("\n") == 6
