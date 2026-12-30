"""Every trial of F17, F18, F19 and the others, with both catalogs. See test_lakehouse_live.py."""

import json
import os
import secrets
import signal
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from threading import Barrier, Timer
from types import SimpleNamespace

import pytest

if not os.environ.get("FAILURE_LAB_LAKEHOUSE"):
    pytest.skip("needs FAILURE_LAB_LAKEHOUSE=1 and PostgreSQL", allow_module_level=True)

from sqlalchemy import create_engine, text

from failure_lab.journal import read_journal
from failure_lab.lakehouse import catalogs, contention_experiment
from failure_lab.lakehouse.campaign import (
    FAMILIES,
    again_with_bounded,
    families_for,
    run_trials,
    trials_for,
)
from failure_lab.lakehouse.cleaning import CLEANERS, WINDOW
from failure_lab.lakehouse.contention import Limits
from failure_lab.lakehouse.contention_experiment import (
    MUST_BE_EMPTY,
    PATIENCE,
    RACERS,
    race,
    troubled,
)
from failure_lab.lakehouse.experiment import new_directory
from failure_lab.lakehouse.maintenance import MARKER
from failure_lab.lakehouse.registry import Registry
from failure_lab.lakehouse.scenarios import CASES, Options
from failure_lab.lakehouse.stage import Stage
from failure_lab.lakehouse.trials import cells

# One worker for each family and catalog, because it runs them once, and several tests look at them.
EACH = {
    family: [
        pytest.param(kind, marks=pytest.mark.xdist_group(f"{family}-{kind}"))
        for kind in catalogs.KINDS
        if family in families_for(kind)
    ]
    for family in FAMILIES
}
EVERY_CELL = [
    pytest.param(kind, family, *cell, marks=pytest.mark.xdist_group(f"{family}-{kind}"))
    for kind in catalogs.KINDS
    for family in families_for(kind)
    for cell in cells(trials_for(family, kind))
]


@pytest.fixture(scope="module")
def evaluated(tmp_path_factory):
    done = {}

    def results(kind: str, family: str) -> dict:
        if (kind, family) not in done:
            root = tmp_path_factory.mktemp(f"{family}-{kind}")
            found = run_trials([family], Options(seed=1, orders=10), kind, root, jobs=3)
            done[kind, family] = {(r["case"], r["strategy"]): r for r in found}
        return done[kind, family]

    return results


@pytest.mark.parametrize(("kind", "family", "case", "strategy"), EVERY_CELL)
def test_the_outcome_is_the_documented_one(kind, family, case, strategy, evaluated):
    result = evaluated(kind, family)[case, strategy]
    trial = FAMILIES[family][0][case]
    assert result["problems"] == []
    assert result["outcome"] == trial.documented(strategy)
    assert result["hypothesis"]["held"] == (
        strategy not in trial.refuted if trial.predicted else None
    )


def test_families_with_a_case_of_the_same_name_can_run_together(tmp_path):
    case = "taken-back-and-expired"
    found = run_trials(["forgotten", "continued"], Options(), "sqlite", tmp_path, 4, case)
    assert len(found) == 11 and all(r["hypothesis"]["as_documented"] for r in found)
    assert len({r["evidence"] for r in found}) == 11


@pytest.mark.parametrize("kind", EACH["cleaned"])
def test_what_is_deleted_was_announced_and_only_in_a_disposable_warehouse(kind, evaluated):
    for (_, strategy), result in evaluated(kind, "cleaned").items():
        directory = Path(result["evidence"])
        plans = [json.loads(p.read_text()) for p in directory.glob("cleaner-*-inventory.json")]
        files = [entry for plan in plans for entry in plan["files"]]
        announced = {entry["file"] for entry in files if entry["decision"] == "delete"}
        marked_for = (directory / "warehouse" / MARKER).read_text().strip()
        assert marked_for.endswith(directory.name.replace("--", "."))
        assert set(result["deleted_names"]) == announced
        if result["outcome"] == "deferred":
            assert result["deferred_because"]
            assert not announced
        # A careful strategy never deletes what it has found to be needed.
        if strategy in ("unreferenced", "older-than", "leases", "fenced", "delete-first"):
            needed = {entry["file"] for entry in files if entry["needed_by"]}
            assert not announced & needed


@pytest.mark.parametrize("kind", EACH["cleaned"])
def test_the_late_writer_was_told_that_it_had_succeeded(kind, evaluated):
    results = evaluated(kind, "cleaned")
    for strategy in ("current-only", "unreferenced", "older-than", "by-report"):
        result = results["late-writer", strategy]
        assert result["hung_was_confirmed"]
        assert result["damage"]["at_the_end"] == {"table": "cannot be opened"}
    for strategy in ("leases", "fenced"):
        result = results["late-writer", strategy]
        assert result["hung_was_confirmed"]
        assert result["divergences"] == []
        assert not any(result["damage"].values())


@pytest.mark.parametrize("kind", EACH["cleaned"])
def test_the_late_writer_really_was_later_than_the_window(kind, evaluated):
    for strategy in CLEANERS:
        if ("late-writer", strategy) not in evaluated(kind, "cleaned"):
            continue
        result = evaluated(kind, "cleaned")["late-writer", strategy]
        lines = read_journal(Path(result["evidence"]) / "journal.jsonl")
        at = {
            x["step"]: datetime.fromisoformat(x["at"])
            for x in lines
            if x["writer"] == "hung" and x["step"] in ("struck", "resumed")
        }
        assert (at["resumed"] - at["struck"]).total_seconds() > WINDOW


@pytest.mark.parametrize("kind", EACH["cleaned"])
def test_a_reader_whose_files_are_gone_gets_an_error_and_no_wrong_answer(kind, evaluated):
    for (case, _), result in evaluated(kind, "cleaned").items():
        if case == "old-reader":
            assert result["reader"]["right"] == (not result["reader"]["missing"])


@pytest.mark.parametrize("kind", EACH["followed"])
def test_the_table_cannot_take_back_what_was_told(kind, evaluated):
    results = evaluated(kind, "followed")
    for strategy in FAMILIES["followed"][0]["taken-back"].expected:
        result = results["taken-back", strategy]
        assert result["told_and_not_true"]
        noticed = strategy != "newer-snapshots"
        assert (result["of_these_corrected"] == result["told_and_not_true"]) == noticed


@pytest.mark.parametrize("kind", EACH["resent"])
def test_a_plain_rollback_forgets_nothing_in_a_ledger_and_everything_in_the_lineage(
    kind, evaluated
):
    results = evaluated(kind, "resent")
    assert (
        results["nobody-decided", "ledger"]["rows"]["observed"]
        < (results["nobody-decided", "lineage"]["rows"]["observed"])
    )
    assert set(results["nobody-decided", "decided"]["said"].values()) == {"done", "undecided"}


@pytest.mark.parametrize("kind", EACH["troubles"])
def test_who_gives_up_does_so_in_time_and_who_does_not_waits_for_ever(kind, evaluated):
    limits = Limits()
    slowest = limits.seconds + limits.statement_timeout_ms / 1000 + 1
    assert slowest <= PATIENCE
    for (case, strategy), result in evaluated(kind, "troubles").items():
        if result["outcome"] == "stuck":
            assert strategy == "conditional"
            assert result["seconds_in_trouble"] >= PATIENCE
        elif strategy != "conditional":
            assert result["seconds_in_trouble"] < slowest, case
        # An unknown result is never called a rejection.
        steps = {x["step"] for x in result["said"]}
        assert not ("rejected" in steps and result["outcome"] != "rejected")


def test_experiments_that_begin_together_can_all_create_the_registry():
    """In a new catalog, `create table if not exists` fails for one of two that run it at once."""
    schema = f"registry_{secrets.token_hex(4)}"
    engine = create_engine(
        catalogs.uri("postgres", catalogs.STATE_DIR),
        connect_args={"options": f"-c search_path={schema}"},
        pool_size=8,
    )
    try:
        for _ in range(10):
            with engine.begin() as db:
                db.execute(text(f"drop schema if exists {schema} cascade"))
                db.execute(text(f"create schema {schema}"))
            together = Barrier(8)

            def create(number: int, together: Barrier = together) -> None:
                registry = Registry(SimpleNamespace(engine=engine, name=f"table-{number}"))
                together.wait(10)
                registry.create()

            with ThreadPoolExecutor(8) as pool:
                list(pool.map(create, range(8)))
    finally:
        with engine.begin() as db:
            db.execute(text(f"drop schema if exists {schema} cascade"))
        engine.dispose()


def test_a_slow_start_of_a_process_is_not_taken_for_waiting(tmp_path, monkeypatch):
    """It was, on a hot machine: nine seconds to start, and five were left for the operation."""
    patience = 4.0
    start = Stage.start

    def slowly(stage, name, *args, **options):
        process = start(stage, name, *args, **options)
        if name == "writer":
            process._process.send_signal(signal.SIGSTOP)
            Timer(patience + 1, process.go_on).start()
        return process

    monkeypatch.setattr(contention_experiment, "PATIENCE", patience)
    monkeypatch.setattr(Stage, "start", slowly)
    options = Options(seed=1, orders=10)
    root = new_directory(tmp_path, "postgres", options)
    [result] = troubled("hung-neighbour", "bounded", options, "postgres", root)
    assert result["outcome"] == "right"
    assert result["seconds_in_trouble"] < patience


@pytest.mark.parametrize("kind", catalogs.KINDS)
def test_f15_and_f16_once_more_with_limits(kind, tmp_path):
    results = again_with_bounded(Options(seed=1, orders=10), kind, tmp_path, jobs=2)
    assert len(results) == len(CASES) - (kind == "sqlite")
    for result in results:
        assert result["problems"] == []
        assert result["outcome"] == "right"


@pytest.mark.parametrize("kind", catalogs.KINDS)
@pytest.mark.parametrize("strategy", RACERS)
def test_nothing_is_lost_or_misreported_in_a_race(kind, strategy, tmp_path):
    result = race(strategy, kind, writers=4, operations=5, root=tmp_path)
    assert {key: result[key] for key in MUST_BE_EMPTY if result[key]} == {}
    settled = result["done"] + result["rejected"] + result["unknown"]
    assert settled + result["not_started"] == result["planned"]
