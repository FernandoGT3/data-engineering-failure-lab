"""Runs the trials of F17, F18, F19 and the others, and keeps the evidence of each."""

import json
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from failure_lab.lakehouse import catalogs
from failure_lab.lakehouse.cleaning_experiment import cleaned
from failure_lab.lakehouse.contention_experiment import troubled
from failure_lab.lakehouse.continuity_experiment import continued
from failure_lab.lakehouse.crosscheck import problems_of, second_reading
from failure_lab.lakehouse.description import describe
from failure_lab.lakehouse.evolution_experiment import changed, later, partitioned, read, written
from failure_lab.lakehouse.experiment import new_directory, run_cells
from failure_lab.lakehouse.explained import GROUPS, TRIALS
from failure_lab.lakehouse.history_experiment import asked, followed, resent
from failure_lab.lakehouse.maintenance_experiment import maintained
from failure_lab.lakehouse.scenarios import BOUNDED, CASES, Options
from failure_lab.lakehouse.stage import ExperimentError
from failure_lab.lakehouse.trials import Trial, cells

Work = Callable[[Options, str, Path], list[dict]]

# What does the trials of a family, and whether each strategy needs a table of its own.
_WORK: dict[str, tuple[Callable, bool]] = {
    "resent": (resent, True),
    "asked": (asked, False),
    "followed": (followed, False),
    "cleaned": (cleaned, True),
    "forgotten": (resent, True),
    "troubles": (troubled, True),
    "maintained": (maintained, True),
    "continued": (continued, True),
    "changed": (changed, True),
    "read": (read, False),
    "written": (written, True),
    "partitioned": (partitioned, True),
    "later": (later, True),
}
FAMILIES = {name: (trials, *_WORK[name]) for name, trials in TRIALS.items()}
INCIDENTS = GROUPS


def families_for(kind: str) -> list[str]:
    """SQLite is a file. It has no connection to lose, and no lock with a timeout of its own."""
    return [name for name in FAMILIES if kind == "postgres" or name != "troubles"]


def trials_for(family: str, kind: str) -> dict[str, Trial]:
    needs_postgres = {name for name, t in FAMILIES[family][0].items() if t.postgres_only}
    skipped = needs_postgres if kind == "sqlite" else set()
    return {name: trial for name, trial in FAMILIES[family][0].items() if name not in skipped}


def _tasks(family: str, case: str | None, kind: str) -> list[tuple[str, tuple]]:
    alone = FAMILIES[family][2]
    chosen = {n: trial for n, trial in trials_for(family, kind).items() if case in (None, n)}
    return [(family, cell) for cell in (cells(chosen) if alone else [(name,) for name in chosen])]


def run_trials(
    families: list[str],
    options: Options,
    kind: str,
    root: Path,
    jobs: int = 4,
    case: str | None = None,
) -> list[dict]:
    catalogs.ensure(kind)
    # One for each family, because some of their cases have the same name.
    directories = {family: new_directory(root, kind, options) for family in families}
    tasks = [task for family in families for task in _tasks(family, case, kind)]

    def run(task: tuple[str, tuple]) -> list[dict]:
        family, cell = task
        try:
            # The name of the directory becomes a part of the name in the catalog, so it is unique.
            return _keep(FAMILIES[family][1](*cell, options, kind, directories[family]))
        except Exception as error:
            raise ExperimentError(f"{family}: {' with '.join(cell)}: {error}") from error

    with ThreadPoolExecutor(jobs) as pool:
        return [result for results in pool.map(run, tasks) for result in results]


def _keep(results: list[dict]) -> list[dict]:
    stage = results[0]["evidence"]
    with stage.catalog.engine.connect() as db:
        location = db.exec_driver_sql(
            f"select metadata_location from iceberg_tables where catalog_name = '{stage.name}'"
        ).scalar_one()
    stage.catalog.engine.dispose()
    reading = second_reading(location)
    problems = problems_of(reading, stage.differs, stage.unreadable)
    for result in results:
        result["evidence"] = str(stage.directory)
        result["second_reading"] = reading
        if problems:
            result["problems"] = [*result["problems"], *problems]
            result["hypothesis"] |= {"held": False, "as_documented": False}
    kept = {
        "metadata": f"warehouse/{'/'.join(location.rsplit('/', 4)[1:])}",
        "table": describe(location),
        "results": [{k: v for k, v in r.items() if k != "evidence"} for r in results],
    }
    (stage.directory / "result.json").write_text(json.dumps(kept, indent=1, default=str) + "\n")
    return results


def again_with_bounded(options: Options, kind: str, root: Path, jobs: int = 4) -> list[dict]:
    """The cases of F15 and F16, with the strategy that gives up."""
    return run_cells([(case, BOUNDED) for case in CASES], options, kind, root, jobs)
