"""Says which code produced a piece of evidence, and where, so that a value can be traced."""

import os
import re
import subprocess
from importlib.metadata import version

from failure_lab.paths import REPO_ROOT


def provenance() -> dict:
    """Names no user and no machine. ``commit`` is None outside of a Git checkout."""
    commit = _git("rev-parse", "HEAD")
    return {
        "version": version("data-engineering-failure-lab"),
        "commit": commit,
        # Then the commit alone does not explain the result.
        "modified": None if commit is None else _git("diff", "--quiet", "HEAD") is None,
        "workflow_run": _workflow_run(),
    }


def _git(*arguments: str) -> str | None:
    try:
        done = subprocess.run(["git", *arguments], cwd=REPO_ROOT, capture_output=True, text=True)
    except FileNotFoundError:
        return None
    return done.stdout.strip() if done.returncode == 0 else None


def _workflow_run() -> str | None:
    """The address of the run of GitHub Actions, or None on any other machine."""
    names = ("GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_RUN_ID")
    server, repository, run = (os.environ.get(name, "") for name in names)
    address = f"{server}/{repository}/actions/runs/{run}"
    known = re.fullmatch(r"https://[\w.-]+/[\w.-]+/[\w.-]+/actions/runs/\d+", address)
    return address if known else None
