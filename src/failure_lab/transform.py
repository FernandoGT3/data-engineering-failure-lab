"""Runs the dbt models of one strategy for one delivery."""

import os
from pathlib import Path

from dbt.cli.main import dbtRunner

from failure_lab.paths import DBT_PROJECT_DIR


class TransformError(RuntimeError):
    """dbt did not complete successfully."""


def run_dbt(database: Path, strategy: str, delivery_seq: int, work_dir: Path) -> None:
    os.environ["FAILURE_LAB_DUCKDB_PATH"] = str(database)
    result = dbtRunner().invoke(
        [
            "--quiet",
            "--no-use-colors",
            "run",
            "--project-dir",
            str(DBT_PROJECT_DIR),
            "--profiles-dir",
            str(DBT_PROJECT_DIR),
            "--target-path",
            str(work_dir / "target"),
            "--log-path",
            str(work_dir / "logs"),
            "--select",
            f"path:models/{strategy}",
            "--vars",
            f"{{delivery_seq: {delivery_seq}}}",
        ]
    )
    if result.success:
        return
    if result.exception is not None:
        raise TransformError(str(result.exception)) from result.exception
    failures = [f"{r.node.name}: {r.message}" for r in result.result if r.status != "success"]
    raise TransformError("; ".join(failures))
