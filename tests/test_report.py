"""The report must say what the artifacts say, and nothing that they do not."""

import json
import shutil
from collections import Counter
from pathlib import Path

import duckdb
import pytest

from failure_lab.catalog import INCIDENTS
from failure_lab.cli import main
from failure_lab.history import load_history
from failure_lab.paths import REPO_ROOT
from failure_lab.report import build_report
from failure_lab.scenarios import SCENARIOS

pytestmark = pytest.mark.xdist_group("varied-history")
JUDGED = ("exposed", "contained", "silent", "refused", "pruned", "right")


@pytest.fixture(scope="module")
def built(varied_history, tmp_path_factory):
    artifacts_dir, ids = varied_history
    output = tmp_path_factory.mktemp("report")
    build_report(artifacts_dir, output)
    report = _json(output / "data" / "report.json")
    rows = {r["run_id"]: r for r in report["runs"]}
    return output, report, {name: rows[i] for name, i in ids.items()}


def _json(path: Path) -> dict:
    return json.loads(path.read_text())


def _raw(varied_history, name: str) -> dict:
    artifacts_dir, ids = varied_history
    return _json(artifacts_dir / "runs" / ids[name] / "result.json")


@pytest.mark.parametrize("name", JUDGED)
def test_every_verdict_and_figure_is_the_recorded_one(varied_history, built, name):
    output, _, rows = built
    raw, row = _raw(varied_history, name), rows[name]
    detail = _json(output / "data" / "runs" / f"{row['run_id']}.json")

    for shown, recorded in (
        ("run_id", "run_id"),
        ("experiment_id", "experiment_id"),
        ("status", "execution_status"),
        ("integrity", "integrity_status"),
        ("expected_integrity", "expected_integrity_status"),
        ("recovery", "recovery"),
    ):
        assert row[shown] == raw[recorded]
    assert row["consumers_exposed"] == (raw["containment"] == "exposed")
    assert row["revenue"] == {s: raw[s]["revenue_cents"] for s in ("expected", "observed")}
    assert row["divergences"] == sum(raw["divergence_counts"].values())
    assert [
        (v["label"], v["consistent"], v["behind"], v["revenue_cents"]) for v in row["views"]
    ] == [
        (o["label"], o["consistent"], o["deliveries_behind"], o["visible"]["revenue_cents"])
        for o in raw["observations"]
    ]
    for same in ("expected", "observed", "divergence_counts", "divergences"):
        assert detail[same] == raw[same]
    assert [a["attempt"] for a in detail["attempts"]] == [a["attempt"] for a in raw["attempts"]]


def test_the_totals_agree_with_the_artifacts(varied_history, built):
    artifacts_dir, _ = varied_history
    _, report, _ = built
    raw = [_raw(varied_history, name) for name in JUDGED]
    totals = report["totals"]
    assert totals["runs"] == len(list((artifacts_dir / "runs").iterdir())) == 9
    assert totals["integrity"] == {
        **Counter(r["integrity_status"] for r in raw),
        "not_evaluated": 3,
    }
    assert totals["exposed"] == sum(r["containment"] == "exposed" for r in raw)
    assert totals["status"] == {"succeeded": 6, "waiting": 1, "interrupted": 1, "unreadable": 1}


def test_a_run_without_a_result_is_never_shown_as_a_success(built):
    _, _, rows = built
    for name, status in (
        ("waiting", "waiting"),
        ("interrupted", "interrupted"),
        ("damaged", "unreadable"),
    ):
        row = rows[name]
        assert (row["status"], row["integrity"]) == (status, "not_evaluated")
        assert row["hypothesis_held"] is row["consumers_exposed"] is None
        assert (row["silent"], row["noticed_by"], row["views"]) == (False, [], [])
        assert row["created_at"]


def test_damaged_evidence_is_named_and_does_not_hide_the_other_runs(built):
    output, _, rows = built
    detail = _json(output / "data" / "runs" / f"{rows['damaged']['run_id']}.json")
    assert set(detail) == {"run_id", "problem"}
    assert "JSONDecodeError" in detail["problem"]


def test_a_pruned_run_keeps_its_verdict_and_says_what_is_gone(built):
    output, _, rows = built
    row = rows["pruned"]
    assert (row["data"], row["integrity"]) == ("removed", "violated")
    detail = _json(output / "data" / "runs" / f"{row['run_id']}.json")
    assert detail["daily_revenue"] is None
    assert detail["divergences"]


def test_silence_means_that_no_alert_was_raised(varied_history, built):
    _, _, rows = built
    assert rows["silent"]["silent"]
    assert _raw(varied_history, "silent")["detection"]["pipeline"] == []
    # Nothing noticed this one either, but there was nothing to notice.
    assert (rows["right"]["noticed_by"], rows["right"]["silent"]) == ([], False)
    # The process of this one died. Somebody had a reason to look.
    assert rows["exposed"]["noticed_by"][-1] == "process"
    assert not rows["exposed"]["silent"]


def test_only_runs_that_differ_in_nothing_but_the_strategy_are_comparable(built):
    _, _, rows = built
    ids = {name: rows[name]["comparison_id"] for name in JUDGED}
    assert ids["exposed"] == ids["contained"]
    assert len(set(ids.values())) == len(ids) - 1


def test_the_end_of_an_attempt_says_how_well_it_is_known(built):
    output, _, rows = built

    def ends(name):
        detail = _json(output / "data" / "runs" / f"{rows[name]['run_id']}.json")
        return [a["end_is"] for a in detail["attempts"]]

    assert ends("exposed")[:2] == ["seen_by_supervisor", "recorded"]
    assert ends("interrupted") == ["unfinished"]
    assert ends("waiting") == []


def test_the_databases_are_never_opened(varied_history, tmp_path, monkeypatch):
    def refuse(*_, **__):
        raise AssertionError("a report must not open a database")

    monkeypatch.setattr(duckdb, "connect", refuse)
    _, count = build_report(varied_history[0], tmp_path)
    assert count == 9


def test_scripts_and_data_have_the_same_content(built):
    output, _, _ = built
    scripts = sorted((output / "data").rglob("*.js"))
    assert len(scripts) == 10
    for script in scripts:
        _, _, content = script.read_text().partition(" = ")
        assert json.loads(content.rstrip(";\n")) == _json(script.with_suffix(".json"))


def test_a_report_contains_no_private_paths(varied_history, tmp_path):
    artifacts_dir, ids = varied_history
    copy = tmp_path / "artifacts" / "runs" / ids["exposed"]
    shutil.copytree(artifacts_dir / "runs" / ids["exposed"], copy, symlinks=True)
    record = _json(copy / "result.json")
    record["error"] = f"cannot open {REPO_ROOT}/x and {Path.home()}/y"
    (copy / "result.json").write_text(json.dumps(record))
    output = tmp_path / "report"
    build_report(tmp_path / "artifacts", output)
    text = "".join(f.read_text() for f in output.rglob("*") if f.is_file())
    assert "cannot open …/x and …/y" in json.dumps(
        _json(output / "data" / "report.json"), ensure_ascii=False
    )
    assert str(REPO_ROOT) not in text and str(Path.home()) not in text


def test_a_report_replaces_a_report_and_nothing_else(varied_history, tmp_path):
    artifacts_dir, ids = varied_history
    build_report(artifacts_dir, tmp_path)
    build_report(artifacts_dir, tmp_path, [ids["silent"]])
    assert [f.stem for f in (tmp_path / "data" / "runs").glob("*.json")] == [ids["silent"]]

    foreign = tmp_path / "foreign"
    (foreign / "data").mkdir(parents=True)
    (foreign / "data" / "report.json").write_text('{"mine": true}')
    with pytest.raises(ValueError, match="does not contain a report"):
        build_report(artifacts_dir, foreign)
    assert _json(foreign / "data" / "report.json") == {"mine": True}


def test_the_command_reports_selected_runs(varied_history, tmp_path, capsys):
    artifacts_dir, ids = varied_history
    where = ["--artifacts-dir", str(artifacts_dir), "--output", str(tmp_path)]
    chosen = ["--run-id", ids["silent"], "--run-id", ids["waiting"][-6:]]
    assert main(["report", *where, *chosen]) == 0
    assert capsys.readouterr().out.startswith("2 runs, open file://")
    report = _json(tmp_path / "data" / "report.json")
    assert {r["run_id"] for r in report["runs"]} == {ids["silent"], ids["waiting"]}
    assert report["selection"] == "selected runs"
    with pytest.raises(SystemExit):
        main(["report", *where, "--run-id", "no-such-run"])


def test_an_empty_history_makes_an_empty_report(tmp_path):
    assert load_history(tmp_path / "none") == []
    build_report(tmp_path / "none", tmp_path / "report")
    report = _json(tmp_path / "report" / "data" / "report.json")
    assert (report["runs"], report["totals"]["runs"]) == ([], 0)


def test_the_catalog_covers_every_incident_and_its_document_exists():
    assert set(INCIDENTS) == {s.incident for s in SCENARIOS.values() if s.incident}
    for incident in INCIDENTS.values():
        assert (REPO_ROOT / incident["document"]).is_file()
