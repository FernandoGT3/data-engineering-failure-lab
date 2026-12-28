"""Runs the dbt models of one strategy for one delivery."""

import os
from collections.abc import Callable
from pathlib import Path

from failure_lab.paths import DBT_PROJECT_DIR

_manifest = None


class TransformError(RuntimeError):
    """dbt did not complete successfully."""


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


def run_dbt(
    database: Path,
    strategy: str,
    delivery_seq: int,
    work_dir: Path,
    before_gold: Callable[[], None] = lambda: None,
) -> None:
    """Materialize Silver and Gold. For the resilient strategy, also run its dbt tests.

    dbt commits each model on its own: this call as a whole is *not* atomic.
    """
    from dbt.cli.main import dbtRunner  # slow to import, and not needed when nothing is left to do

    def on_event(event) -> None:
        if event.info.name != "NodeStart":
            return
        node = event.data.node_info
        if node.resource_type == "model" and node.node_name.endswith("_daily_revenue"):
            before_gold()

    os.environ["FAILURE_LAB_DUCKDB_PATH"] = str(database)
    options = [
        "--project-dir",
        str(DBT_PROJECT_DIR),
        "--profiles-dir",
        str(DBT_PROJECT_DIR),
        "--target-path",
        str(work_dir / "target"),
        "--log-path",
        str(work_dir / "logs"),
    ]
    result = dbtRunner(manifest=_parsed_project(options), callbacks=[on_event]).invoke(
        [
            "--quiet",
            "--no-use-colors",
            "build" if strategy == "resilient" else "run",
            *options,
            "--select",
            f"path:models/{strategy.replace('-', '_')}",
            "--vars",
            f"{{delivery_seq: {delivery_seq}}}",
        ]
    )
    if result.success:
        return
    if result.exception is not None:
        raise TransformError(str(result.exception)) from result.exception
    failures = [
        f"{r.node.name}: {r.message}"
        for r in result.result
        if r.status not in ("success", "pass", "warn", "skipped")
    ]
    raise TransformError("; ".join(failures))
