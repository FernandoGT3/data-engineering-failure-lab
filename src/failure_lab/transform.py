"""Runs the dbt models of one strategy for one delivery."""

import json
import os
import shutil
import threading
from collections.abc import Callable, Sequence
from functools import wraps
from pathlib import Path

from failure_lab.database import connect
from failure_lab.paths import DBT_PROJECT_DIR
from failure_lab.regression import UPDATE_KEYS

# The tests that come with dbt. Everything else in dbt_project/tests/ was written for this domain.
CONVENTIONAL_TESTS = ("unique", "not_null", "accepted_values", "relationships")

_manifests: dict[str | None, object] = {}

# dbt reads the database path from an environment variable and keeps process-wide state, so two
# threads using it at once would write to each other's database.
_dbt = threading.RLock()

_DATA_TESTS = ("--exclude-resource-type", "unit_test")


class TransformError(RuntimeError):
    """dbt did not complete successfully."""


class StateRejected(TransformError):
    """The models ran, but a dbt test failed. The same data would fail it again."""

    def __init__(self, message: str, tests: Sequence[str] = ()) -> None:
        super().__init__(message)
        self.tests = list(tests)


def _one_at_a_time(function):
    @wraps(function)
    def serialized(*args, **kwargs):
        with _dbt:
            try:
                return function(*args, **kwargs)
            finally:
                _close_database()

    return serialized


def _close_database() -> None:
    """dbt-duckdb keeps the database open after an invocation, which locks out other processes."""
    from dbt.adapters.duckdb.connections import DuckDBConnectionManager

    DuckDBConnectionManager.close_all_connections()


def _parsed_project(options: list[str], update_key: str | None = None):
    """Parse the dbt project once per process; it would otherwise dominate the run time.

    SQL is still compiled on every invocation, with that invocation's ``delivery_seq``. The update
    key is part of a model's configuration, which dbt evaluates only here.
    """
    if update_key not in _manifests:
        from dbt.cli.main import dbtRunner

        result = dbtRunner().invoke(
            ["--quiet", "--no-use-colors", "parse", *options, "--vars", _vars(0, update_key)]
        )
        if not result.success:
            raise TransformError(f"dbt could not parse the project: {result.exception}")
        _manifests[update_key] = result.result
    return _manifests[update_key]


def _vars(delivery_seq: int, update_key: str | None = None) -> str:
    return json.dumps({"delivery_seq": delivery_seq, **UPDATE_KEYS.get(update_key, {})})


@_one_at_a_time
def run_dbt(
    database: Path,
    strategy: str,
    delivery_seq: int,
    work_dir: Path,
    before_gold: Callable[[], None] = lambda: None,
    update_key: str | None = None,
    rebuild: bool = False,
) -> list[str]:
    """Materialize Silver and Gold. For the resilient strategy, also run its dbt tests.

    dbt commits each model on its own: this call as a whole is *not* atomic. Returns the tests
    that reported a warning. ``rebuild`` recomputes the current state from the event history instead
    of updating it. ``update_key`` deploys an F06 regression.
    """
    from dbt.cli.main import dbtRunner  # slow to import, and not needed when nothing is left to do

    def on_event(event) -> None:
        if event.info.name != "NodeStart":
            return
        node = event.data.node_info
        if node.resource_type == "model" and node.node_name.endswith("_daily_revenue"):
            before_gold()

    os.environ["FAILURE_LAB_DUCKDB_PATH"] = str(database)
    options = _options(work_dir)
    manifest = _parsed_project(options, update_key)
    result = dbtRunner(manifest=manifest, callbacks=[on_event]).invoke(
        [
            "--quiet",
            "--no-use-colors",
            # Unit tests judge the code, not the data, so they do not belong in every delivery.
            *(["build", *_DATA_TESTS] if strategy == "resilient" else ["run"]),
            *options,
            *(["--full-refresh"] if rebuild else []),
            "--select",
            _models_of(strategy),
            "--vars",
            _vars(delivery_seq, update_key),
        ]
    )
    if result.success:
        return [r.node.name for r in result.result if r.status == "warn"]
    if result.exception is not None:
        raise TransformError(str(result.exception)) from result.exception
    if any(r.status == "fail" for r in result.result):
        rejected = [r for r in result.result if r.status == "fail"]
        raise StateRejected(
            "; ".join(f"{r.node.name}: {r.message}" for r in rejected),
            [_describe_test(r, strategy)["test"] for r in rejected],
        )
    failures = [
        f"{r.node.name}: {r.message}"
        for r in result.result
        if r.status not in ("success", "pass", "warn", "skipped")
    ]
    raise TransformError("; ".join(failures))


@_one_at_a_time
def probe_with_dbt_tests(
    database: Path, strategy: str, delivery_seq: int, work_dir: Path
) -> list[dict]:
    """Ask what the dbt tests would have said about a state, without affecting the experiment.

    Used for the controls, whose pipelines do not run any test. It works on a copy of the database,
    because dbt keeps its connection open and would lock out the next attempt's process.
    """
    from dbt.cli.main import dbtRunner

    copy = work_dir / "probe" / database.name  # same file name: dbt derives the catalog from it
    copy.parent.mkdir(parents=True, exist_ok=True)
    with connect(database) as connection:
        connection.execute("checkpoint")
    shutil.copyfile(database, copy)
    os.environ["FAILURE_LAB_DUCKDB_PATH"] = str(copy)
    options = _options(work_dir)
    result = dbtRunner(manifest=_parsed_project(options)).invoke(
        [
            "--log-level",
            "none",  # failing tests are the expected answer here, not something to print
            "test",
            *_DATA_TESTS,
            *options,
            "--select",
            _models_of(strategy),
            "--vars",
            _vars(delivery_seq),
        ]
    )
    copy.unlink()
    if result.exception is not None or result.result is None:
        raise TransformError(f"dbt could not run the tests: {result.exception}")
    return [_describe_test(r, strategy) for r in result.result]


@_one_at_a_time
def unit_test_models(
    database: Path, strategy: str, update_key: str | None, work_dir: Path
) -> list[dict]:
    """Run the dbt unit tests of a strategy, as its deployment pipeline would have.

    They use rows written in the test and never read or change a table, but dbt looks up the column
    types of the inputs, so it needs a database where those exist.
    """
    from dbt.cli.main import dbtRunner

    os.environ["FAILURE_LAB_DUCKDB_PATH"] = str(database)
    options = _options(work_dir)
    result = dbtRunner(manifest=_parsed_project(options, update_key)).invoke(
        [
            "--log-level",
            "none",
            "test",
            "--resource-type",
            "unit_test",
            *options,
            "--select",
            _models_of(strategy),
            "--vars",
            _vars(0, update_key),
        ]
    )
    if result.exception is not None or result.result is None:
        raise TransformError(f"dbt could not run the unit tests: {result.exception}")
    return [{"test": r.node.name, "status": str(r.status)} for r in result.result]


def _describe_test(result, strategy: str) -> dict:
    schema = strategy.replace("-", "_")
    name = result.node.test_metadata.name
    # "baseline_orders" -> "orders", so that strategies can be compared.
    model = result.node.attached_node.split(".")[-1].removeprefix(f"{schema}_")
    column = f".{result.node.column_name}" if result.node.column_name else ""
    return {
        "test": f"{name}({model}{column})",
        "kind": "conventional" if name in CONVENTIONAL_TESTS else "domain",
        "status": str(result.status),
        "failures": result.failures,
    }


def _models_of(strategy: str) -> str:
    return f"path:models/{strategy.replace('-', '_')}"


def _options(work_dir: Path) -> list[str]:
    return [
        "--project-dir",
        str(DBT_PROJECT_DIR),
        "--profiles-dir",
        str(DBT_PROJECT_DIR),
        "--target-path",
        str(work_dir / "target"),
        "--log-path",
        str(work_dir / "logs"),
    ]
