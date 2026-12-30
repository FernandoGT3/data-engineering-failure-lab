"""Every experiment of the lakehouse lab, with both catalogs. Start PostgreSQL, and ask for them:

    uv run failure-lab lakehouse up
    FAILURE_LAB_LAKEHOUSE=1 uv run pytest tests/test_lakehouse_live.py

They are skipped otherwise, so no other test needs Docker or these packages.
"""

import json
import os
import subprocess
from pathlib import Path

import pytest

if not os.environ.get("FAILURE_LAB_LAKEHOUSE"):
    pytest.skip("needs FAILURE_LAB_LAKEHOUSE=1 and PostgreSQL", allow_module_level=True)

from failure_lab.journal import read_journal
from failure_lab.lakehouse import catalogs
from failure_lab.lakehouse.experiment import cells_for, run_cells
from failure_lab.lakehouse.scenarios import CASES, CELLS, POINTS, STRATEGIES, Options
from failure_lab.lakehouse.storm import STORM_STRATEGIES, storm

# One worker for each catalog, because it runs the experiments once, and all tests look at them.
EVERY_CELL = [
    pytest.param(kind, *cell, marks=pytest.mark.xdist_group(f"lakehouse-{kind}"))
    for kind in catalogs.KINDS
    for cell in cells_for(kind, CELLS)
]
POSTGRES = pytest.mark.xdist_group("lakehouse-postgres")
EACH_CATALOG = pytest.mark.parametrize(
    "kind",
    [pytest.param(k, marks=pytest.mark.xdist_group(f"lakehouse-{k}")) for k in catalogs.KINDS],
)


@pytest.fixture(scope="module")
def evaluated(tmp_path_factory):
    done = {}

    def results(kind: str) -> dict:
        if kind not in done:
            root = tmp_path_factory.mktemp(kind)
            found = run_cells(CELLS, Options(seed=1, orders=10), kind, root)
            done[kind] = {(r["case"], r["strategy"]): r for r in found}
        return done[kind]

    return results


@pytest.mark.parametrize(("kind", "case", "strategy"), EVERY_CELL)
def test_the_outcome_is_the_documented_one(kind, case, strategy, evaluated):
    result = evaluated(kind)[case, strategy]
    outcome = CASES[case].documented(strategy)
    assert result["problems"] == []
    assert result["outcome"] == outcome
    assert result["hypothesis"]["as_documented"]
    assert result["hypothesis"]["held"] == (strategy not in CASES[case].refuted)
    assert (result["integrity_status"] == "violated") == (outcome == "wrong")
    assert bool(result["reported"]["rejected"]) == (outcome == "rejected")
    # What is wrong is wrong without any error: this is what makes it dangerous.
    assert all(a["exit_code"] in (0, 5) for a in result["attempts"][-1:])


@EACH_CATALOG
def test_no_strategy_loses_a_file_that_is_needed_or_cleans_up_after_a_crash(kind, evaluated):
    for (case, _), result in evaluated(kind).items():
        assert not any(files["missing"] for files in result["storage"].values())
        if case.startswith("crash-"):
            killed, end = (
                {name for files in look["storage"].values() for name in files["unreferenced"]}
                for look in result["looks"]
            )
            assert killed <= end
            assert bool(killed) == (CASES[case].point not in ("planned", "committed"))


@EACH_CATALOG
def test_the_processes_really_died_or_really_waited(kind, evaluated):
    for (case, _), result in evaluated(kind).items():
        point = CASES[case].point
        if point is None:
            continue
        lines = read_journal(Path(result["evidence"]) / "journal.jsonl")
        [struck] = [x for x in lines if x["step"] == "struck"]
        assert struck["point"] == point in POINTS
        after = lines[lines.index(struck) + 1 :]
        own = [x["step"] for x in after if x["writer"] == struck["writer"] and x["attempt"] == 1]
        # Killed: not one word more. Frozen: it went on where it was.
        assert own[:1] == (
            [] if struck["how"] == "kill" or case == "killed-writer" else ["resumed"]
        )
        codes = {(a["writer"], a["attempt"]): a["exit_code"] for a in result["attempts"]}
        died = struck["how"] == "kill" or case == "killed-writer"
        assert (codes[struck["writer"], 1] == -9) == died


@EACH_CATALOG
def test_the_outcome_is_not_what_tells_a_good_strategy_from_a_lucky_one(kind, evaluated):
    """Without a fault all are right, and each but ``conditional`` is wrong or gives up somewhere"""
    results = evaluated(kind)
    for strategy in STRATEGIES:
        outcomes = {r["outcome"] for (_, s), r in results.items() if s == strategy}
        assert results["healthy", strategy]["outcome"] == "right"
        assert (outcomes == {"right"}) == (strategy == "conditional")


@EACH_CATALOG
@pytest.mark.parametrize("strategy", STORM_STRATEGIES)
def test_writers_that_race_lose_nothing(kind, strategy, tmp_path):
    result = storm(strategy, kind, writers=5, operations=6, root=tmp_path)
    assert result["failed"] == 0
    assert result["lost"] == result["twice"] == result["problems"] == []
    assert result["there_but_rejected"] == result["there_but_not_reported"] == []
    if strategy == "conditional":
        assert result["done"] == 30


@POSTGRES
def test_a_reply_that_is_lost_leaves_a_commit_that_nobody_was_told_about(evaluated):
    result = evaluated("postgres")["reply-lost", "operation-id"]
    lines = read_journal(Path(result["evidence"]) / "journal.jsonl")
    first = [
        x for x in lines if x["attempt"] == 1 and x["operation"] == CASES["reply-lost"].operation
    ]
    assert not {"confirmed", "refused", "done"} & {x["step"] for x in first}
    [lost] = [s for s in result["snapshots"] if s["operation_id"] == first[0]["operation"]]
    assert lost["was_current"]
    [again] = [
        x
        for x in lines
        if x["attempt"] == 2 and x["step"] == "done" and x["operation"] == first[0]["operation"]
    ]
    assert (again["how"], again["snapshot"]) == ("found in the snapshots", lost["id"])


@POSTGRES
def test_a_writer_that_hangs_inside_the_catalog_stops_all_others(evaluated):
    """The row of the table is locked until PostgreSQL knows that the writer is gone."""
    result = evaluated("postgres")["killed-writer", "conditional"]
    looks = {look["at"]: look for look in result["looks"]}
    assert looks["first waits"]["metadata"] == looks["before"]["metadata"]
    assert looks["first committed"]["metadata"] != looks["before"]["metadata"]


@POSTGRES
def test_the_evidence_does_not_contain_the_password(evaluated):
    password = catalogs.PASSWORD_FILE.read_text()
    root = Path(evaluated("postgres")["reply-lost", "conditional"]["evidence"]).parent
    files = [path for path in root.rglob("*") if path.is_file()]
    assert len(files) > 1000
    assert not [path for path in files if password.encode() in path.read_bytes()]
    assert oct(catalogs.PASSWORD_FILE.stat().st_mode)[-3:] == "600"


@POSTGRES
def test_the_catalog_is_not_reachable_from_other_machines_and_stays_small():
    done = subprocess.run(
        [
            "docker",
            "ps",
            "--all",
            "--format",
            "json",
            "--filter",
            f"label=com.docker.compose.project={catalogs.PROJECT}",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    [container] = [json.loads(line) for line in done.stdout.splitlines()]
    assert container["Ports"] == f"127.0.0.1:{catalogs.PORT}->5432/tcp"
    limit = subprocess.run(
        ["docker", "inspect", "--format", "{{.HostConfig.Memory}}", container["Names"]],
        capture_output=True,
        text=True,
        check=True,
    )
    assert int(limit.stdout) == 128 * 1024 * 1024
