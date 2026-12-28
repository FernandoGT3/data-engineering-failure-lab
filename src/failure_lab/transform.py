"""Runs the dbt models of one strategy for one delivery."""

import os
import shutil
import threading
from collections.abc import Callable
from functools import wraps
from pathlib import Path

from failure_lab.database import connect
from failure_lab.paths import DBT_PROJECT_DIR

# The tests that come with dbt. Everything else in dbt_project/tests/ was written for this domain.
CONVENTIONAL_TESTS = ("unique", "not_null", "accepted_values", "relationships")

_manifest = None

# dbt reads the database path from an environment variable and keeps process-wide state, so two
# threads using it at once would write to each other's database.
_dbt = threading.RLock()


class TransformError(RuntimeError):
    """dbt did not complete successfully."""


class StateRejected(TransformError):
    """The models ran, but a dbt test failed. The same data would fail it again."""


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


def _parsed_project(options: list[str]):
    """Parse the dbt project once per process; it would otherwise dominate the run time.

    SQL is still compiled on every invocation, with that invocation's ``delivery_seq``.
    """
    global _manifest
    if _manifest is None:
        from dbt.cli.main import dbtRunner

        result = dbtRunner().invoke(
            ["--quiet", "--no-use-colors", "parse", *options, "--vars", "{delivery_seq: 0}"]
        )
        if not result.success:
            raise TransformError(f"dbt could not parse the project: {result.exception}")
        _manifest = result.result
    return _manifest


@_one_at_a_time
def run_dbt(
    database: Path,
    strategy: str,
    delivery_seq: int,
    work_dir: Path,
    before_gold: Callable[[], None] = lambda: None,
) -> list[str]:
    """Materialize Silver and Gold. For the resilient strategy, also run its dbt tests.

    dbt commits each model on its own: this call as a whole is *not* atomic. Returns the tests
    that reported a warning.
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
    result = dbtRunner(manifest=_parsed_project(options), callbacks=[on_event]).invoke(
        [
            "--quiet",
            "--no-use-colors",
            "build" if strategy == "resilient" else "run",
            *options,
            "--select",
            _models_of(strategy),
            "--vars",
            f"{{delivery_seq: {delivery_seq}}}",
        ]
    )
    if result.success:
        return [r.node.name for r in result.result if r.status == "warn"]
    if result.exception is not None:
        raise TransformError(str(result.exception)) from result.exception
    if any(r.status == "fail" for r in result.result):
        rejected = [f"{r.node.name}: {r.message}" for r in result.result if r.status == "fail"]
        raise StateRejected("; ".join(rejected))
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
            *options,
            "--select",
            _models_of(strategy),
            "--vars",
            f"{{delivery_seq: {delivery_seq}}}",
        ]
    )
    copy.unlink()
    if result.exception is not None or result.result is None:
        raise TransformError(f"dbt could not run the tests: {result.exception}")
    return [_describe_test(r, strategy.replace("-", "_")) for r in result.result]


def _describe_test(result, schema: str) -> dict:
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
