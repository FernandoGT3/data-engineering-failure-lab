"""What the Explorer is told about the lakehouse lab. Needs no package, no catalog and no service.

The fixture has the results and the journals of a few real runs, without their tables.
"""

import json
import shutil
import subprocess
import sys

import pytest

from failure_lab.export_check import find_problems
from failure_lab.lakehouse.evidence import CELLS_OF_ALL, collect, undocumented
from failure_lab.lakehouse.explained import FAMILIES, GROUPS, INCIDENTS, SAME_AS, TRIALS, who
from failure_lab.paths import FIXTURES_DIR, REPO_ROOT
from failure_lab.report import build_report

EVIDENCE = FIXTURES_DIR / "lakehouse-evidence"
CHECKED = ("matrix", "zombie-writer", "conditional")


def raw() -> dict[tuple, dict]:
    """By catalog, family, case and strategy, read without the collector."""
    found = {}
    for path in EVIDENCE.glob("*/*/result.json"):
        kept = json.loads(path.read_text())
        for result in kept.get("results", [kept]):
            family = result.get("family", "matrix").lower()
            found[result["catalog"], family, result["case"], result["strategy"]] = result
    return found


@pytest.fixture
def evidence(tmp_path):
    return shutil.copytree(EVIDENCE, tmp_path / "evidence")


def change(evidence, name: str, **changes) -> None:
    (path,) = evidence.glob(f"*postgres*/{name}/result.json")
    kept = json.loads(path.read_text())
    for result in kept.get("results", [kept]):
        result |= changes
    path.write_text(json.dumps(kept))


def cell(overview: dict, *wanted) -> dict:
    (row,) = (r for r in overview["runs"] if (r["family"], r["case"], r["strategy"]) == wanted)
    return row


def population(overview: dict, name: str) -> dict:
    return next(p for p in overview["populations"] if p["id"] == name)


def test_every_outcome_is_the_recorded_one():
    overview, details = collect(EVIDENCE)
    recorded = raw()
    shown = {(r["catalog"], r["family"], r["case"], r["strategy"]): r for r in overview["runs"]}
    assert set(shown) == {k for k in recorded if k[0] == "postgres"}
    for key, row in shown.items():
        result = recorded[key]
        assert row["outcome"] == result["outcome"]
        assert row["hypothesis"]["held"] == result["hypothesis"]["held"]
        assert row["second_reading"] == result["second_reading"]["agree"]
        detail = details[row["id"]]
        assert detail["rows"] == result.get("rows")
        assert len(detail["attempts"]) == len(result["attempts"])
        assert detail["table"]["state"] in ("described", "gone", "unsupported")


def test_the_other_catalog_is_a_comparison_and_not_another_result(evidence):
    row = cell(collect(evidence)[0], "resent", "one-was-wrong", "decided")
    assert row["catalog"] == "postgres"
    assert row["other_catalog"] == {"name": "sqlite", "outcome": "right"}
    change(evidence, "one-was-wrong--decided", outcome="wrong")
    overview = collect(evidence)[0]
    assert population(overview, "F17")["other_catalog"] == {"recorded": 1, "same": 0}


def test_what_was_not_run_is_counted_as_missing_and_never_as_right(tmp_path):
    overview = collect(EVIDENCE)[0]
    assert [p["planned"] for p in overview["populations"]] == [98, 58, 114, 56, 15, 19, 18, 36]
    recorded = {p["id"]: p["recorded"] for p in overview["populations"]}
    assert recorded["memory"] == recorded["bounded"] == 0
    assert population(overview, "memory")["outcomes"] == {}
    assert sum(recorded.values()) == len(overview["runs"])
    missing = undocumented(overview)
    assert len(missing) == len(CELLS_OF_ALL) - len(overview["runs"])
    assert all(problem.endswith("not run") for problem in missing)
    nothing, details = collect(tmp_path / "nowhere")
    assert nothing["runs"] == [] and details == {} and nothing["origin"] is None
    assert len(undocumented(nothing)) == len(CELLS_OF_ALL) == 414


def test_a_damaged_result_is_missing_and_does_not_hide_the_others(evidence):
    before = collect(evidence)[0]["runs"]
    (path,) = evidence.glob("*/young-writer--unreferenced/result.json")
    path.write_text(path.read_text()[:500])
    after = collect(evidence)[0]
    assert len(after["runs"]) == len(before) - 1
    assert "cleaned young-writer unreferenced: not run" in undocumented(after)


def test_a_result_that_contradicts_the_documentation_is_named(evidence):
    change(evidence, "zombie-writer--conditional", hypothesis=dict.fromkeys(HYPOTHESIS, False))
    found = collect(evidence)[0]
    assert f"{' '.join(CHECKED)}: not as documented" in undocumented(found)
    assert population(found, "matrix")["refuted"] == 1
    assert population(found, "matrix")["undocumented"] == 1


HYPOTHESIS = ("outcome", "held", "as_documented")


def test_not_compared_is_neither_agreement_nor_difference(evidence):
    change(evidence, "zombie-writer--conditional", second_reading=None)
    overview, details = collect(evidence)
    row = cell(overview, *CHECKED)
    assert row["second_reading"] is None
    assert details[row["id"]]["second_reading"]["because"]
    counts = population(overview, "matrix")["second_reading"]
    assert counts == {"agree": 1, "differ": 0, "not_compared": 1}
    # The damage of an unsafe cleaner leaves a table that nobody can compare.
    cleaned = cell(overview, "cleaned", "young-writer", "unreferenced")
    assert cleaned["second_reading"] in (None, True)


def test_a_refuted_hypothesis_and_an_observation_are_told_apart():
    overview = collect(EVIDENCE)[0]
    refuted = cell(overview, "partitioned", "refined-and-repeated", "operation-id")
    observed = cell(overview, "changed", "remove-old-partition-source", "pyiceberg")
    assert refuted["hypothesis"]["predicted"] and not observed["hypothesis"]["predicted"]
    f18 = population(overview, "F18")
    assert f18["observed_only"] == 1 and f18["held"] + f18["refuted"] == f18["recorded"] - 1


def test_runs_with_other_data_are_not_counted_with_the_documented_ones(evidence):
    (about,) = {p.parent.parent for p in evidence.glob("*postgres*/zombie*/result.json")}
    path = about / "experiment.json"
    path.write_text(
        json.dumps(json.loads(path.read_text()) | {"options": {"seed": 7, "orders": 9}})
    )
    overview = collect(evidence)[0]
    assert cell(overview, *CHECKED)["options"] == {"seed": 7, "orders": 9}
    assert "matrix zombie-writer conditional: not run" in undocumented(overview)
    assert population(overview, "matrix")["recorded"] == 0
    assert population(overview, "matrix")["outcomes"] == {}
    assert len(collect(evidence, matrix_only=True)[0]["runs"]) < len(overview["runs"])


def test_of_repeated_runs_the_last_one_counts(evidence):
    (first,) = {p.parent.parent for p in evidence.glob("*postgres*/zombie*/result.json")}
    shutil.copytree(first, evidence / f"2099{first.name[4:]}")
    (path,) = evidence.glob("2099*/zombie-writer--conditional/result.json")
    path.write_text(json.dumps(json.loads(path.read_text()) | {"outcome": "wrong"}))
    assert cell(collect(evidence)[0], *CHECKED)["outcome"] == "wrong"


def test_the_steps_are_in_the_order_of_the_clock_and_name_who_did_them():
    overview, details = collect(EVIDENCE)
    steps = details[cell(overview, *CHECKED)["id"]]["steps"]
    assert [s["at"] for s in steps] == sorted(s["at"] for s in steps)
    assert len({s["writer"] for s in steps}) == 2
    assert {"struck", "resumed"} <= {s["step"] for s in steps}


def test_races_are_not_right_or_wrong():
    races = collect(EVIDENCE)[0]["races"]
    assert len(races["races"]) == 27 and "outcome" not in races["races"][0]
    assert all(isinstance(race["untrue"], int) for race in races["races"])
    assert len(races["guesses"]) == 6


def test_no_place_and_no_name_of_this_machine_gets_into_a_report(evidence, tmp_path):
    where = f"cannot open {REPO_ROOT}/artifacts/x and /home/a-user-name/warehouse/f.parquet"
    change(evidence, "name-reused--by-name", reasons=[where], problems=[where])
    output = tmp_path / "site"
    build_report(tmp_path / "no-batch", output, lakehouse_dir=evidence)
    text = "".join(p.read_text() for p in (output / "data").rglob("*.json"))
    assert "cannot open" in text and "a-user-name" not in text and str(REPO_ROOT) not in text
    assert not find_problems(output)


def test_a_report_can_be_made_without_the_packages_of_the_lab():
    code = (
        "import sys\n"
        "sys.modules |= dict.fromkeys(('pyiceberg', 'pyarrow', 'sqlalchemy', 'psycopg'))\n"
        "from pathlib import Path\n"
        "from failure_lab.lakehouse.evidence import collect\n"
        f"print(len(collect(Path({str(EVIDENCE)!r}))[0]['runs']))"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert int(done.stdout) == len(collect(EVIDENCE)[0]["runs"])


def test_every_word_every_strategy_and_every_incident_is_explained():
    assert set(FAMILIES) == {"matrix", "bounded", *TRIALS}
    assert {f for families in GROUPS.values() for f in families} == set(TRIALS)
    for family, trials in TRIALS.items():
        said = {o for t in trials.values() for o in (*t.expected.values(), *t.refuted.values())}
        assert said <= set(FAMILIES[family]["words"]), family
    assert all(who(family, strategy) for family, _, strategy in CELLS_OF_ALL)
    # One name, and two programs. The page of a writer must not describe a reader.
    assert who("read", "by-name") != who("written", "by-name")
    assert who("asked", "by-lineage") != who("followed", "by-lineage")
    assert {"F15", "F16", *GROUPS} == set(INCIDENTS)
    for incident in INCIDENTS.values():
        assert (REPO_ROOT / incident["document"]).exists(), incident["document"]


def test_no_description_refers_to_a_case_that_is_not_named():
    for family in collect(EVIDENCE)[0]["families"]:
        cases = list(family["cases"])
        for name, case in family["cases"].items():
            assert case["description"].startswith("The same") == bool(case["same_as"]), name
            if case["same_as"]:
                assert cases.index(case["same_as"]) < cases.index(name)
    assert {(f, c) for f, c in SAME_AS if f not in ("matrix", "bounded")} <= {
        (family, case) for family, trials in TRIALS.items() for case in trials
    }
