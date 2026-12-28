"""F05: the hash proves which file was sent, not that the pipeline can read it correctly."""

import json
from datetime import datetime

import duckdb
import pytest

from failure_lab import runner
from failure_lab.contract import verify_delivery, write_manifest
from failure_lab.faults import DRIFTS, deliver_in_order, drift_schema
from failure_lab.history import load_history
from failure_lab.ingestion import land_delivery, publish_batch
from failure_lab.journal import read_journal
from failure_lab.runner import ExperimentConfig, run_experiment
from failure_lab.schemas import CONTRACTS
from failure_lab.telemetry import prometheus
from failure_lab.transform import TransformError


@pytest.mark.parametrize(
    ("drift", "status", "reasons"),
    [
        ("optional-field", "accepted", ()),
        ("undeclared-field", "rejected", ("field channel is not part of version 1",)),
        ("removed-field", "rejected", ("required field amount_cents is missing",)),
        (
            "renamed-field",
            "rejected",
            (
                "field amount is not part of version 1",
                "required field amount_cents is missing",
            ),
        ),
        (
            "changed-type",
            "rejected",
            ("field amount_cents is DECIMAL(12,2), but version 1 declares BIGINT",),
        ),
        ("unsupported-version", "unverifiable", ("schema version 3 is not supported",)),
        # Nothing in the file or its manifest gives it away. This is a limit of the contract.
        ("changed-meaning", "accepted", ()),
    ],
)
def test_every_drift_gets_the_right_verdict(tmp_path, fixture_batches, drift, status, reasons):
    delivery = drift_schema(deliver_in_order(fixture_batches), 2, drift)[1]
    directory = land_delivery(delivery, tmp_path).path.parent
    verdict = verify_delivery(directory, "batch-002")
    # None of these reasons is a wrong hash: the producer declared exactly the file it sent.
    found = tuple(r.removeprefix("batch-002.parquet: ") for r in verdict.reasons)
    assert (verdict.status, found) == (status, reasons)


def test_a_required_field_without_a_value_is_rejected(tmp_path, fixture_batches):
    data = tmp_path / "batch-002.parquet"
    publish_batch(fixture_batches[1], data, "* replace (nullif(sequence, 2) as sequence)")
    write_manifest(tmp_path, "0002-batch-002", "batch-002", data, 3)
    verdict = verify_delivery(tmp_path, "batch-002")
    assert verdict.reasons == ("batch-002.parquet: required field sequence is empty in 2 records",)


def test_an_optional_field_may_be_absent_but_not_of_another_type(tmp_path, fixture_batches):
    data = tmp_path / "batch-002.parquet"
    for select, status in (("*", "accepted"), ("*, 7 as channel", "rejected")):
        publish_batch(fixture_batches[1], data, select)
        write_manifest(tmp_path, "0002-batch-002", "batch-002", data, 3, schema_version=2)
        assert verify_delivery(tmp_path, "batch-002").status == status


def test_every_supported_version_can_be_read_by_a_pipeline_written_for_the_previous_one():
    for version in range(2, max(CONTRACTS) + 1):
        added = set(CONTRACTS[version]) - set(CONTRACTS[version - 1])
        assert set(CONTRACTS[version - 1]) <= set(CONTRACTS[version])
        assert added and not any(field.required for field in added)


def _run(tmp_path, strategy, drift, **options):
    config = ExperimentConfig("schema-drift", strategy, source="fixture", drift=drift, **options)
    record = run_experiment(config, tmp_path)
    return record, tmp_path / "runs" / record["run_id"]


def _revenue(record):
    return [o["visible"]["revenue_cents"] for o in record["observations"]]


def test_the_resilient_strategy_waits_for_a_readable_copy(tmp_path):
    for drift in ("undeclared-field", "removed-field", "changed-type", "unsupported-version"):
        record, _ = _run(tmp_path, "resilient", drift)
        assert (record["integrity_status"], record["containment"]) == ("conformant", "contained")
        before, after = record["observations"]
        assert before["layers"]["publication"] == {"generation": 1, "through_delivery_seq": 1}
        assert before["layers"]["bronze"] == [1, 3]  # the refused file never got there
        assert after["layers"]["publication"]["through_delivery_seq"] == 4
        assert 0 < record["metrics"]["detection_seconds"] < 5


def test_a_compatible_version_is_processed_without_delay_and_kept_as_sent(tmp_path):
    record, run_dir = _run(tmp_path, "resilient", "optional-field")
    assert record["integrity_status"] == "conformant"
    assert record["metrics"]["deliveries_refused"] == 0
    assert [d["injected_fault"] for d in record["deliveries"]] == [None, "F05", "F05"]
    declared = json.loads((run_dir / "landing/0002-batch-002/manifest.json").read_text())
    assert declared["schema_version"] == 2
    file = run_dir / "landing/0002-batch-002/batch-002.parquet"
    assert duckdb.sql(f"select distinct channel from '{file}'").fetchall() == [("web",)]


def test_a_missing_column_stops_the_baseline_loudly_and_for_good(tmp_path):
    record, run_dir = _run(tmp_path, "baseline", "removed-field")
    assert record["execution_status"] == record["expected_execution_status"] == "failed"
    assert [a["outcome"] for a in record["attempts"]] == ["failed", "failed"]
    # Not finishing is an operational failure. The data is old, but never wrong.
    assert record["containment"] == "contained"
    assert record["integrity_status"] == "violated"
    assert record["detection"]["pipeline"] == ["pipeline stopped by BinderException"]
    # Neither the valid batch behind it nor the corrected copy is ever reached.
    received = {e["delivery_seq"] for e in read_journal(run_dir / "journal.jsonl") if "rows" in e}
    assert received == {1, 2}
    assert "recovery_seconds" not in record["metrics"]


def test_a_changed_type_is_converted_silently_by_the_baseline(tmp_path):
    record, _ = _run(tmp_path, "baseline", "changed-type")
    assert record["execution_status"] == "succeeded"
    assert record["containment"] == "exposed"
    # The only paid order of the batch was worth 100.00, and is now worth 1.00.
    assert _revenue(record)[0] == 4600
    # At that point, nobody knows: not the pipeline, and none of the dbt tests.
    assert record["detection"]["pipeline"] == []
    assert list(record["detection"]["conventional_dbt_tests"]) == ["after resend"]
    assert record["detection"]["domain_dbt_tests"] == {}


def test_a_changed_meaning_gets_past_every_defence(tmp_path):
    """A documented limit. The correction then conflicts with what was accepted before."""
    record, _ = _run(tmp_path, "resilient", "changed-meaning")
    assert record["expected_integrity_status"] == record["integrity_status"] == "violated"
    assert record["containment"] == "exposed"
    assert record["metrics"]["deliveries_refused"] == 0
    assert record["observed"]["rows"]["quarantined_events"] == 6  # both versions of three events


def test_the_pipeline_says_so_when_a_correction_contradicts_what_it_had(tmp_path):
    """The alert explains nothing and repairs nothing. But nobody has to find out by accident."""
    record, run_dir = _run(tmp_path, "resilient", "changed-meaning")
    conflicts = record["conflicts"]
    assert (conflicts["events"], conflicts["versions"]) == (3, 6)
    assert conflicts["kinds"] == {"identity": 3}
    assert conflicts["deliveries"] == [2, 4]
    assert "events in identity conflict" in record["detection"]["pipeline"]
    # Too late to protect consumers: before the correction there was nothing to compare with.
    assert record["detection"]["conflicts_noticed"] == "after resend"
    assert record["containment"] == "exposed"
    # Counted from the arrival of the copy that revealed the conflict, not of the wrong batch.
    journal = read_journal(run_dir / "journal.jsonl")
    [came] = [e["at"] for e in journal if e["step"] == "received" and e["delivery_seq"] == 4]
    noticed = next(e["at"] for e in journal if e["step"] == "conflicts-checked" and e["events"])
    waited = datetime.fromisoformat(noticed) - datetime.fromisoformat(came)
    assert record["metrics"]["detection_seconds"] == round(waited.total_seconds(), 3)
    [run] = load_history(tmp_path)
    assert (run["conflicts"]["events"], run["conflicts"]["orders"]) == (3, conflicts["orders"])
    assert 'conflicts_open{scenario="schema-drift",strategy="resilient",unit="versions"} 6' in (
        prometheus([run], tmp_path / "runs")
    )


def test_strategies_without_a_quarantine_claim_nothing_about_conflicts(tmp_path):
    record, _ = _run(tmp_path, "baseline", "changed-meaning")
    assert record["conflicts"] is None
    assert not [s for s in record["detection"]["pipeline"] if "conflict" in s]


def test_a_failure_of_the_lab_is_not_taken_for_a_failure_of_the_pipeline(tmp_path, monkeypatch):
    def broken(*args, **kwargs):
        raise TransformError("dbt could not parse the project")

    monkeypatch.setattr("failure_lab.pipeline.run_dbt", broken)
    record, _ = _run(tmp_path, "resilient", "removed-field")
    assert record["execution_status"] == "failed"
    assert record["integrity_status"] == "not_evaluated"
    assert [a["as_planned"] for a in record["attempts"]] == [False]


def test_invalid_requests_are_refused(fixture_batches):
    deliveries = deliver_in_order(fixture_batches)
    for position, drift in ((0, "removed-field"), (4, "removed-field"), (1, "nonsense")):
        with pytest.raises(ValueError, match="drift"):
            drift_schema(deliveries, position, drift)


@pytest.mark.parametrize("strategy", ["baseline", "resilient"])
def test_a_drift_in_the_very_first_delivery(tmp_path, strategy):
    record, _ = _run(tmp_path, strategy, "removed-field", drift_batch=1)
    assert record["integrity_status"] == record["expected_integrity_status"]
    assert record["execution_status"] == record["expected_execution_status"]
    assert record["containment"] == "contained"


def test_the_matrix_covers_every_drift():
    from failure_lab.evaluation import cases

    assert {o["drift"] for _, o in cases(3) if "drift" in o} == set(DRIFTS)
    assert runner.RESULT_SCHEMA_VERSION == 5
