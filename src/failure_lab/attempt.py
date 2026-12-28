"""Runs one attempt in a process of its own, so that killing it is a real process death.

The process is forked from a clean server that has only imported modules: it has no open database,
no dbt state and no threads, as if it had just been started, but skips several seconds of imports.
"""

import json
import os
import traceback
from multiprocessing import get_context
from pathlib import Path

from failure_lab.interruption import InjectedFault
from failure_lab.journal import Journal
from failure_lab.pipeline import run_pipeline

EXIT_FAILED, EXIT_INJECTED = 1, 70


def run_in_new_process(run_dir: Path, attempt: int) -> int:
    """Return the exit code: negative if the process died from a signal."""
    context = get_context("forkserver")
    context.set_forkserver_preload(["dbt.cli.main", "failure_lab.runner"])
    process = context.Process(target=_child, args=(run_dir, attempt))
    process.start()
    process.join()
    return process.exitcode


def _child(run_dir: Path, attempt: int) -> None:
    from failure_lab.runner import ExperimentConfig, prepare

    log = os.open(run_dir / f"attempt-{attempt}.log", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    os.dup2(log, 1)
    os.dup2(log, 2)
    code = 0
    try:
        config = ExperimentConfig(**json.loads((run_dir / "config.json").read_text()))
        experiment = prepare(config)
        stage = experiment.stages[attempt - 1]
        run_pipeline(
            run_dir,
            config.strategy,
            experiment.deliveries[: stage.upto],
            Journal(run_dir / "journal.jsonl", attempt),
            stage.interruption,
        )
    except InjectedFault:
        traceback.print_exc()
        code = EXIT_INJECTED
    except BaseException:
        traceback.print_exc()
        code = EXIT_FAILED
    raise SystemExit(code)
