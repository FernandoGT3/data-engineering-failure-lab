import json
import re
from datetime import timedelta
from pathlib import Path

import pytest
from google.protobuf import json_format
from opentelemetry.proto.trace.v1.trace_pb2 import TracesData

from failure_lab import runner
from failure_lab.cli import main
from failure_lab.expectations import FIRST_DAY
from failure_lab.experiment import ExperimentConfig, experiment_id, prepare
from failure_lab.history import describe, find_run, load_history
from failure_lab.journal import read_journal
from failure_lab.live import move_clock
from failure_lab.locking import RunLock, RunLocked
from failure_lab.retention import BULK, prunable, prune
from failure_lab.runner import advance, create_run, run_experiment
from failure_lab.telemetry import prometheus, trace


def _config(scenario, strategy="resilient", **options):
    return ExperimentConfig(scenario, strategy, source="fixture", **options)


KILLED_TWICE = _config("partial-write", fail_times=2)


@pytest.fixture(scope="module")
def lab(tmp_path_factory):
    """A history with one run of each kind. Tests only read it."""
    artifacts_dir = tmp_path_factory.mktemp("artifacts")
    records = {
        "killed": run_experiment(KILLED_TWICE, artifacts_dir),
        "exposed": run_experiment(_config("partial-write", "baseline"), artifacts_dir),
        "refused": run_experiment(_config("partial-delivery"), artifacts_dir),
        "missing": run_experiment(_config("missing-delivery", arrival="never"), artifacts_dir),
    }
    return artifacts_dir, {name: r["run_id"] for name, r in records.items()}


def test_the_history_answers_what_happened(lab):
    artifacts_dir, ids = lab
    runs = {r["run_id"]: r for r in load_history(artifacts_dir)}
    assert len(runs) == 4

    killed = runs[ids["killed"]]
    assert (killed["incident"], killed["status"], killed["integrity"]) == (
        "F04",
        "succeeded",
        "conformant",
    )
    assert killed["outcomes"] == ["killed", "killed", "completed", "completed"]
    assert killed["consumers_exposed"] is False
    assert killed["recovery_seconds"] > 0
    assert killed["last_publication"] == {"generation": 3, "through_delivery_seq": 3}

    exposed = runs[ids["exposed"]]
    assert exposed["consumers_exposed"] is True
    assert (exposed["integrity"], exposed["hypothesis_held"]) == ("violated", True)
    assert exposed["last_publication"] is None

    assert [d["verdict"] for d in runs[ids["refused"]]["deliveries_refused"]] == ["rejected"]
    assert runs[ids["missing"]]["absent_batches"] == {"batch-002": "missing"}


def test_the_status_of_a_run_follows_from_who_is_working_on_it(tmp_path, monkeypatch):
    run_dir = create_run(_config("healthy"), tmp_path)
    assert describe(run_dir)["status"] == "waiting"
    with RunLock(run_dir):
        assert describe(run_dir)["status"] == "running"

    def fail(*_):
        raise OSError("disk")

    def die(*_):
        raise SystemExit  # leaves the attempt open, as a crash would

    with monkeypatch.context() as patch:
        patch.setattr(runner, "perform", fail)
        advance(run_dir)
        assert describe(run_dir)["status"] == "failed"
        patch.setattr(runner, "perform", die)
        with pytest.raises(SystemExit):
            advance(run_dir)
    progress = json.loads((run_dir / "progress.json").read_text())
    assert [a["outcome"] for a in progress["attempts"]] == ["failed", None]
    assert describe(run_dir)["status"] == "interrupted"
    advance(run_dir)
    assert describe(run_dir)["status"] == "succeeded"

    (run_dir / "result.json").write_text('{"half": ')
    assert describe(run_dir)["status"] == "unreadable"


def test_a_live_run_waits_between_deliveries(tmp_path):
    run_dir = create_run(_config("missing-delivery"), tmp_path, live=True)
    move_clock(run_dir, FIRST_DAY + timedelta(hours=2, minutes=45))
    advance(run_dir)
    summary = describe(run_dir)
    assert (summary["status"], summary["integrity"]) == ("waiting", "not_evaluated")
    assert summary["absent_batches"] == {"batch-002": "late"}


def test_runs_of_the_earlier_phases_can_still_be_read(tmp_path):
    """They had neither attempts nor observations, and no config.json."""
    run_dir = tmp_path / "runs" / "20250101T000000Z-duplicate-batch-baseline-abcdef"
    run_dir.mkdir(parents=True)
    old = {
        "result_schema_version": 1,
        "scenario": "duplicate-batch",
        "strategy": "baseline",
        "incident": "F01",
        "execution_status": "succeeded",
        "integrity_status": "violated",
        "started_at": "2025-01-01T00:00:00+00:00",
    }
    (run_dir / "result.json").write_text(json.dumps(old))
    (run,) = load_history(tmp_path)
    assert (run["status"], run["integrity"], run["strategy"]) == (
        "succeeded",
        "violated",
        "baseline",
    )
    assert run["hypothesis_held"] is None
    assert 'scenario="duplicate-batch"' in prometheus([run], tmp_path / "runs")


def test_a_run_is_found_by_any_unambiguous_part_of_its_id(lab):
    artifacts_dir, ids = lab
    assert find_run(artifacts_dir, ids["killed"][-6:]).name == ids["killed"]
    for reference in ("partial-write", "nothing-like-this", "../runs"):
        with pytest.raises(ValueError, match="matches"):
            find_run(artifacts_dir, reference)


def _metrics(artifacts_dir):
    text = prometheus(load_history(artifacts_dir), artifacts_dir / "runs")
    samples = re.findall(r"^failure_lab_(\w+)\{(.*)\} (\S+)$", text, re.MULTILINE)
    assert len(samples) == sum(not line.startswith("#") for line in text.splitlines())
    return {(name, labels): float(value) for name, labels, value in samples}


def test_the_metrics_agree_with_the_runs(lab):
    metrics = _metrics(lab[0])
    killed = 'scenario="partial-write",strategy="resilient"'
    assert metrics["attempts", f'{killed},outcome="killed"'] == 2
    assert metrics["attempts", f'{killed},outcome="completed"'] == 2
    assert metrics["publications", killed] == 3
    assert metrics["recoveries", f'{killed},result="succeeded"'] == 1
    assert metrics["deliveries_behind_max", killed] == 1
    exposed = 'scenario="partial-write",strategy="baseline"'
    assert metrics["runs_exposing_inconsistent_data", exposed] == 1
    assert metrics["divergences", exposed] > 0
    missing = 'scenario="missing-delivery",strategy="resilient"'
    assert metrics["batches_absent", f'{missing},state="missing"'] == 1
    refused = 'scenario="partial-delivery",strategy="resilient"'
    assert metrics["deliveries_refused", f'{refused},verdict="rejected"'] == 1
    assert metrics["step_seconds_sum", 'strategy="resilient",step="transform"'] > 0


def _spans(document):
    (resource,) = document["resourceSpans"]
    return resource["scopeSpans"][0]["spans"]


def test_a_trace_connects_the_attempts_of_every_process(lab):
    artifacts_dir, ids = lab
    run_dir = artifacts_dir / "runs" / ids["killed"]
    document = trace(run_dir)
    spans = _spans(document)
    root, attempts = spans[0], [s for s in spans if s["name"].startswith("attempt")]

    assert len({s["traceId"] for s in spans}) == 1
    assert len({s["spanId"] for s in spans}) == len(spans)
    assert {s["parentSpanId"] for s in attempts} == {root["spanId"]}
    assert {s["parentSpanId"] for s in spans[1:]} == {root["spanId"]} | {
        s["spanId"] for s in attempts
    }
    # The two attempts that were killed could not have closed a span themselves.
    assert [s["status"].get("message") for s in attempts] == ["killed", "killed", None, None]
    assert [e["name"] for e in attempts[0]["events"]] == ["fault-injected"]
    published = [e for e in read_journal(run_dir / "journal.jsonl") if e["step"] == "published"]
    assert sum(s["name"] == "publish" for s in spans) == len(published)
    for span in spans[1:]:
        assert int(span["startTimeUnixNano"]) <= int(span["endTimeUnixNano"])
        assert int(root["startTimeUnixNano"]) <= int(span["startTimeUnixNano"])
    assert trace(run_dir) == document


def test_a_trace_is_valid_otlp(lab):
    document = trace(lab[0] / "runs" / lab[1]["killed"])
    for span in _spans(document):
        # The one deviation of OTLP from protobuf's JSON mapping: identifiers are hexadecimal.
        assert re.fullmatch("[0-9a-f]{32}", span["traceId"])
        assert re.fullmatch("[0-9a-f]{16}", span["spanId"])
        for name in ("traceId", "spanId", "parentSpanId"):
            span.pop(name, None)
    message = json_format.ParseDict(document, TracesData())  # rejects any unknown field
    assert len(message.resource_spans[0].scope_spans[0].spans) == len(_spans(document))


def _files(directory: Path):
    return {p.relative_to(directory) for p in directory.rglob("*") if p.is_file()}


def test_pruning_keeps_the_evidence_and_the_experiment_can_be_repeated(tmp_path):
    config = _config("duplicate-batch")
    record = run_experiment(config, tmp_path)
    run_dir = tmp_path / "runs" / record["run_id"]
    before = describe(run_dir)

    assert prunable(tmp_path, keep=1) == []
    ((candidate, size),) = prunable(tmp_path, keep=0)
    assert candidate == run_dir
    assert size > 0
    prune(run_dir)

    assert not any((run_dir / name).exists() for name in BULK)
    assert describe(run_dir) == before
    assert prunable(tmp_path, keep=0) == []
    with pytest.raises(ValueError, match="pruned"):
        advance(run_dir)
    saved = ExperimentConfig(**json.loads((run_dir / "config.json").read_text()))
    assert experiment_id(prepare(saved)) == record["experiment_id"]


def test_only_successful_runs_that_nobody_uses_are_pruned(tmp_path):
    waiting = create_run(_config("healthy"), tmp_path)
    done = tmp_path / "runs" / run_experiment(_config("healthy"), tmp_path)["run_id"]
    assert [d for d, _ in prunable(tmp_path, keep=0)] == [done]
    with RunLock(done):
        assert prunable(tmp_path, keep=0) == []
        with pytest.raises(RunLocked):
            prune(done)
    assert (done / "lab.duckdb").exists()
    assert (waiting / "expected_state.json").exists()


def test_the_command_line_reads_the_history_without_changing_it(lab, capsys):
    artifacts_dir, ids = lab
    before = _files(artifacts_dir)

    def cli(*arguments):
        code = main([*arguments, "--artifacts-dir", str(artifacts_dir)])
        return code, capsys.readouterr().out

    code, out = cli("history", "--incident", "F03", "--json")
    assert code == 0
    assert {r["run_id"] for r in json.loads(out)} == {ids["refused"], ids["missing"]}
    assert "batch-002 missing" in cli("history", "--limit", "1")[1]
    shown = cli("inspect", ids["killed"])[1]
    assert shown.count("killed") == 2
    assert "generation 3" in shown
    assert "rejected: " in cli("inspect", ids["refused"])[1]
    assert cli("inspect", ids["missing"], "--batch", "batch-002")[1] == "batch-002: missing\n"
    assert cli("inspect", ids["missing"], "--batch", "batch-099")[1] == "batch-099: unknown\n"
    assert "nothing was removed" in cli("prune", "--keep", "0")[1]
    assert "resourceSpans" in json.loads(cli("trace", ids["killed"])[1])
    assert cli("metrics")[0] == 0
    assert _files(artifacts_dir) == before


def test_the_command_line_drives_and_resumes_runs(tmp_path, capsys):
    where = ["--artifacts-dir", str(tmp_path)]
    assert main(["start", "missing-delivery", "--source", "fixture", *where]) == 0
    run_id = capsys.readouterr().out.strip()
    assert main(["clock", run_id, "--hours", "24", *where]) == 0
    with RunLock(tmp_path / "runs" / run_id):
        assert main(["resume", run_id, *where]) == 1
    assert "is in use" in capsys.readouterr().err
    assert main(["resume", run_id, *where]) == 0
    with pytest.raises(SystemExit) as usage:
        main(["clock", run_id, "--hours", "-1", *where])
    assert usage.value.code == 2
