"""Runs one attempt in a process of its own, so that killing it is a real process death.

The process is forked from a clean server that has only imported modules: it has no open database,
no dbt state and no threads, as if it had just been started, but skips several seconds of imports.
"""

import os
import traceback
from multiprocessing import get_context, reduction
from pathlib import Path

from failure_lab.interruption import InjectedFault
from failure_lab.journal import Journal
from failure_lab.scenarios import Stage

EXIT_FAILED, EXIT_INJECTED = 1, 70


class _SharedLock:
    """Hands the run's lock to the child, which then keeps the run locked for as long as it lives.

    The descriptor is duplicated, not reopened: both processes hold the same lock.
    """

    def __init__(self, fd: int) -> None:
        self.fd = fd

    def __getstate__(self):
        return reduction.DupFd(self.fd)

    def __setstate__(self, duplicate) -> None:
        self.fd = duplicate.detach()


def run_in_new_process(
    run_dir: Path, attempt: int, stage: Stage, correlation: dict, lock_fd: int
) -> int:
    """Return the exit code: negative if the process died from a signal."""
    context = get_context("forkserver")
    context.set_forkserver_preload(["dbt.cli.main", "failure_lab.runner"])
    process = context.Process(
        target=_child, args=(run_dir, attempt, stage, correlation, _SharedLock(lock_fd))
    )
    process.start()
    process.join()
    return process.exitcode


def _child(run_dir: Path, attempt: int, stage: Stage, correlation: dict, _lock) -> None:
    from failure_lab.runner import load_experiment, perform

    log = os.open(run_dir / f"attempt-{attempt}.log", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    os.dup2(log, 1)
    os.dup2(log, 2)
    code = 0
    try:
        journal = Journal(run_dir / "journal.jsonl", attempt, correlation)
        journal.append({"step": "attempt-started", "label": stage.label})
        perform(run_dir, *load_experiment(run_dir), stage, journal)
    except InjectedFault:
        traceback.print_exc()
        code = EXIT_INJECTED
    except BaseException:
        traceback.print_exc()
        code = EXIT_FAILED
    raise SystemExit(code)
