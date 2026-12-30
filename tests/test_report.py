"""The report must say what the artifacts say, and nothing that they do not."""

import json
import random
import shutil
from collections import Counter
from itertools import combinations
from pathlib import Path

import duckdb
import pytest

from failure_lab.catalog import INCIDENTS, describe_case
from failure_lab.cli import main
from failure_lab.evaluation import cases
from failure_lab.export_check import find_problems
from failure_lab.history import load_history
from failure_lab.paths import FIXTURES_DIR, REPO_ROOT
from failure_lab.report import build_report, position
from failure_lab.scenarios import SCENARIOS, default_options

pytestmark = pytest.mark.xdist_group("varied-history")
JUDGED = ("exposed", "contained", "silent", "refused", "pruned", "right", "disputed")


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
    [totals] = [g["totals"] for g in report["groups"] if g["id"] == "all"]
    assert totals["runs"] == len(list((artifacts_dir / "runs").iterdir())) == 10
    assert totals["judged"] == len(raw)
    assert (totals["held"], totals["refuted"]) == (len(raw), 0)
    assert totals["integrity"] == {
        **Counter(r["integrity_status"] for r in raw),
        "not_evaluated": 3,
    }
    assert totals["exposed"] == sum(r["containment"] == "exposed" for r in raw)
    assert (totals["silent"], totals["alerted_late"]) == (2, 1)
    assert totals["status"] == {"succeeded": 7, "waiting": 1, "interrupted": 1, "unreadable": 1}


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


def test_an_alert_after_the_correction_is_neither_silence_nor_protection(varied_history, built):
    output, _, rows = built
    row, raw = rows["disputed"], _raw(varied_history, "disputed")
    assert row["conflicts"]["events"] == raw["conflicts"]["events"] == 3
    assert row["detection"]["conflict"]["too_late"]
    assert (row["silent"], row["alerted_late"]) == (False, True)
    detail = _json(output / "data" / "runs" / f"{row['run_id']}.json")
    assert detail["conflicts"] == raw["conflicts"]
    # A strategy without a quarantine did not look, which is not the same as finding nothing.
    assert rows["silent"]["detection"]["conflict"]["result"] == "unknown"
    assert rows["contained"]["detection"]["conflict"]["result"] == "silent"


def test_a_run_from_before_the_alert_is_not_reinterpreted(varied_history, tmp_path):
    artifacts_dir, ids = varied_history
    copy = tmp_path / "artifacts" / "runs" / ids["disputed"]
    shutil.copytree(artifacts_dir / "runs" / ids["disputed"], copy, symlinks=True)
    record = _json(copy / "result.json")
    del record["conflicts"], record["detection"]["conflicts_noticed"]
    record["detection"]["pipeline"] = ["warning from has_contiguous_sequences"]
    (copy / "result.json").write_text(json.dumps(record))
    journal = (copy / "journal.jsonl").read_text().splitlines()
    kept = [line for line in journal if json.loads(line)["step"] != "conflicts-checked"]
    (copy / "journal.jsonl").write_text("\n".join(kept) + "\n")
    build_report(tmp_path / "artifacts", tmp_path / "report")
    [row] = _json(tmp_path / "report" / "data" / "report.json")["runs"]
    assert row["conflicts"] is None
    assert row["detection"]["conflict"]["result"] == "unknown"
    assert (row["silent"], row["alerted_late"]) == (True, False)


def test_the_matrix_and_other_runs_are_counted_apart(varied_history, tmp_path):
    artifacts_dir, ids = varied_history
    (tmp_path / "runs").symlink_to(artifacts_dir / "runs")
    matrix = ("exposed", "contained", "disputed")
    for name, rows in (("one", [{"run_id": ids[n]} for n in matrix]), ("broken", [1])):
        (tmp_path / "evaluations" / name).mkdir(parents=True)
        (tmp_path / "evaluations" / name / "evaluation.json").write_text(json.dumps(rows))
    build_report(tmp_path, tmp_path / "report")
    groups = _json(tmp_path / "report" / "data" / "report.json")["groups"]
    assert {g["id"]: (g["totals"]["runs"], g["totals"]["judged"]) for g in groups} == {
        "baseline": (1, 1),
        "resilient": (2, 2),
        "matrix": (3, 3),
        "additional": (7, 4),
    }


def test_every_variant_of_the_matrix_has_a_name_of_its_own():
    titles = [describe_case(name, default_options(name, 5) | o) for name, o in cases(5)]
    assert len(set(titles)) == len(titles)
    # Options that nobody has settled yet, or that this version does not know, are no obstacle.
    assert describe_case("partial-delivery", {"damage": "altered"}) == "Partial delivery"
    assert describe_case("schema-drift", {"drift": "from-the-future"}) == "Schema drift"
    assert describe_case(None, {}) == "Unknown"


def test_the_order_of_the_cases_does_not_depend_on_the_order_of_the_runs():
    rows = [
        {
            "incident": SCENARIOS[scenario].incident,
            "scenario": scenario,
            "options": default_options(scenario, 5) | options,
            "dataset": {"source": "generated", "seed": seed, "orders": 20, "batches": 5},
            "comparison_id": None,
            "strategy": strategy,
        }
        for scenario, options in cases(5)
        for seed in (42, 255)
        for strategy in SCENARIOS[scenario].compared
    ]

    def arranged(order: int) -> list[tuple]:
        """The same results, but started in another order and with other random ids."""
        chance = random.Random(order)
        chance.shuffle(rows)
        for second, row in enumerate(rows):
            row["run_id"] = f"20250101T0000{second // 4:02}Z-{chance.randbytes(3).hex()}"
        chance.shuffle(rows)  # nor does it matter in which order they are read
        return [
            (
                r["incident"],
                describe_case(r["scenario"], r["options"]),
                r["dataset"]["seed"],
                r["strategy"],
            )
            for r in sorted(rows, key=position)
        ]

    first = arranged(0)
    assert len(set(first)) == len(rows) == 120
    assert all(arranged(n) == first for n in range(1, 20))
    assert [*dict.fromkeys(incident for incident, *_ in first)] == [*INCIDENTS, None]
    assert [case for i, case, seed, s in first if (i, seed, s) == ("F03", 42, "resilient")] == [
        "Batch 3 arrives cut short",
        "Batch 3 arrives without its data",
        "Batch 3 arrives with a wrong amount",
        "Batch 3 arrives without its manifest",
        "Batch 3 arrives with a damaged manifest",
        "Batch 3 arrives after its deadline",
        "Batch 3 never arrives",
    ]
    assert [s for i, _, seed, s in first if (i, seed) == ("F02", 42)] == [
        "baseline",
        "arrival-order",
        "resilient",
    ]


def test_every_run_has_a_place_and_repetitions_are_shown_by_age(built):
    _, report, _ = built
    assert report["runs"] == sorted(report["runs"], key=position)
    known = next(r for r in report["runs"] if r["scenario"] == "late-events")
    strange = [
        known | {"run_id": "2"},
        known | {"run_id": "1"},
        known | {"options": known["options"] | {"late_batch": "from the future"}},
        known | {"strategy": None},
        known | {"incident": "F99", "scenario": "from the future", "options": {}, "dataset": {}},
    ]
    assert [strange.index(r) for r in sorted(strange, key=position)] == [1, 0, 3, 2, 4]


def test_a_run_without_a_result_belongs_to_the_case_that_it_was_going_to_be(built):
    _, _, rows = built
    # It only recorded what was asked for, and the finished one also what followed from it.
    assert rows["interrupted"]["comparison_id"] == rows["right"]["comparison_id"]
    assert rows["waiting"]["case"] == "missing-delivery missing_batch=2 arrival=after-deadline"
    assert rows["waiting"]["integrity"] == "not_evaluated"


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
    _, laboratories = build_report(varied_history[0], tmp_path)
    assert laboratories["batch"]["with_result"] == 7


def test_scripts_and_data_have_the_same_content(built):
    output, _, _ = built
    scripts = sorted((output / "data").rglob("*.js"))
    assert len(scripts) == 13  # ten runs, their list, and the two other labs
    for script in scripts:
        _, _, content = script.read_text().partition(" = ")
        assert json.loads(content.rstrip(";\n")) == _json(script.with_suffix(".json"))


def test_a_report_contains_no_private_paths(varied_history, tmp_path):
    artifacts_dir, ids = varied_history
    copy = tmp_path / "artifacts" / "runs" / ids["exposed"]
    shutil.copytree(artifacts_dir / "runs" / ids["exposed"], copy, symlinks=True)
    record = _json(copy / "result.json")
    elsewhere = ["/home/jane.roe/z", "/Users/jane.roe/z", r"C:\Users\jane.roe\z", "/tmp/z"]
    record["error"] = f"cannot open {REPO_ROOT}/x and {Path.home()}/y, " + ", ".join(elsewhere)
    (copy / "result.json").write_text(json.dumps(record))
    output = tmp_path / "report"
    build_report(tmp_path / "artifacts", output)
    text = "".join(f.read_text() for f in output.rglob("*") if f.is_file())
    shown = r"cannot open …/x and …/y, …/z, …/z, …\z, …/z"
    assert shown in json.dumps(_json(output / "data" / "report.json"), ensure_ascii=False).replace(
        r"\\", "\\"
    )
    assert str(REPO_ROOT) not in text and str(Path.home()) not in text
    assert "jane.roe" not in text and "/tmp/" not in text
    assert find_problems(output) == []


@pytest.mark.parametrize(
    ("content", "problem"),
    [
        ("/home/jane.roe/lab", "a path of a user"),
        ("see /tmp/pytest", "a temporary path"),
        ("write to someone@example.com", "an email address"),
        ("ghp_" + "a" * 36, "a token"),
        ("postgres://user:pass@host/db", "a password in an address"),
        ("value-from-the-environment", "the value of $LAB_API_TOKEN"),
    ],
)
def test_the_export_check_finds_what_must_not_be_published(
    built, tmp_path, monkeypatch, capsys, content, problem
):
    monkeypatch.setenv("LAB_API_TOKEN", "value-from-the-environment")
    site = tmp_path / "site"
    shutil.copytree(built[0], site)
    assert main(["check-export", str(site)]) == 0
    (site / "data" / "extra.json").write_text(json.dumps(content))
    assert main(["check-export", str(site)]) == 1
    # It names the file and the problem, and does not repeat the value in a public log.
    errors = capsys.readouterr().err
    assert errors.strip() == f"data/extra.json: {problem}"


def test_the_export_check_refuses_other_files_and_other_directories(built, tmp_path):
    site = tmp_path / "site"
    shutil.copytree(built[0], site)
    (site / "lab.duckdb").write_bytes(b"\x00")
    (site / "link.json").symlink_to(site / "index.html")
    problems = find_problems(site)
    assert "lab.duckdb: an unexpected type of file" in problems
    assert "link.json: a link, which GitHub Pages does not accept" in problems
    assert "not a generated site" in find_problems(tmp_path)[0]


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
    assert capsys.readouterr().out.startswith("batch      1 run with a result, 1 without one\n")
    report = _json(tmp_path / "data" / "report.json")
    assert {r["run_id"] for r in report["runs"]} == {ids["silent"], ids["waiting"]}
    assert report["selection"] == "selected runs"
    with pytest.raises(SystemExit):
        main(["report", *where, "--run-id", "no-such-run"])


LABS = {
    "batch": "7 runs with a result, 2 without one, 1 that cannot be read",
    "streaming": "5 runs with a result",
    "lakehouse": "11 runs with a result, 27 races",
}


@pytest.mark.parametrize(
    "there",
    [there for n in range(4) for there in combinations(LABS, n)],
    ids=lambda there: "-".join(there) or "nothing",
)
def test_the_command_counts_each_laboratory_on_its_own(varied_history, tmp_path, capsys, there):
    """It said "0 runs" after 43 experiments of the lakehouse lab, because it counted batch only."""
    evidence = {
        "--artifacts-dir": varied_history[0],
        "--streaming-dir": FIXTURES_DIR / "streaming-evidence",
        "--lakehouse-dir": FIXTURES_DIR / "lakehouse-evidence",
    }
    where = ["--output", str(tmp_path / "site")]
    for lab, (option, directory) in zip(LABS, evidence.items(), strict=True):
        where += [option, str(directory if lab in there else tmp_path / "none" / lab)]
    assert main(["report", *where]) == 0
    *lines, last = capsys.readouterr().out.splitlines()
    said = dict(line.split(maxsplit=1) for line in lines)
    assert said == {lab: text if lab in there else "no runs" for lab, text in LABS.items()}
    assert last.startswith("open file://")


def test_commands_that_only_know_batch_say_so(tmp_path, capsys):
    for command, said in (("history", "0 of 0 batch runs"), ("prune", "0 batch runs")):
        assert main([command, "--artifacts-dir", str(tmp_path)]) == 0
        assert said in capsys.readouterr().out


def test_what_is_left_out_of_a_report_is_counted(tmp_path):
    streams = shutil.copytree(FIXTURES_DIR / "streaming-evidence", tmp_path / "streams")
    lake = shutil.copytree(FIXTURES_DIR / "lakehouse-evidence", tmp_path / "lake")
    dead, damaged, old, *_ = sorted(streams.glob("*/runs/*/result.json"))
    dead.unlink()
    damaged.write_text('{"case":')
    old.write_text(json.dumps(json.loads(old.read_text()) | {"strategy": "of-an-earlier-version"}))
    dead, damaged, old, *_ = sorted(lake.glob("*/*--*/result.json"))
    dead.unlink()
    damaged.write_text('{"results": [')
    # Earlier versions of the lab had one directory more, for the family.
    shutil.move(old.parent, old.parent.parent / "family" / old.parent.name)
    where = {"artifacts_dir": tmp_path / "none", "output": tmp_path / "site"}
    others = {"streaming_dir": streams, "lakehouse_dir": lake}
    _, laboratories = build_report(**where, **others)
    assert laboratories == _json(tmp_path / "site" / "data" / "report.json")["laboratories"]
    empty = {"included": True, "with_result": 0, "without_result": 0, "unreadable": 0}
    assert laboratories == {
        "batch": empty,
        "streaming": empty | {"with_result": 2, "without_result": 1, "unreadable": 2},
        # The first of them was also run with SQLite, and that result is still there.
        "lakehouse": empty | {"with_result": 9, "without_result": 1, "unreadable": 2, "races": 27},
    }
    # The documented experiments are complete, or they are not published. Nothing else is counted.
    _, only = build_report(**where, **others, matrix_only=True)
    assert {(lab["without_result"], lab["unreadable"]) for lab in only.values()} == {(0, 0)}
    _, without = build_report(**where)
    assert [lab["included"] for lab in without.values()] == [True, False, False]


def test_an_empty_history_makes_an_empty_report(tmp_path):
    assert load_history(tmp_path / "none") == []
    build_report(tmp_path / "none", tmp_path / "report")
    report = _json(tmp_path / "report" / "data" / "report.json")
    assert (report["runs"], [g["totals"]["runs"] for g in report["groups"]]) == ([], [0])


def test_the_catalog_covers_every_incident_and_its_document_exists():
    assert set(INCIDENTS) == {s.incident for s in SCENARIOS.values() if s.incident}
    for incident in INCIDENTS.values():
        assert (REPO_ROOT / incident["document"]).is_file()
