"""Append-only evidence of what each attempt did.

The journal explains a run after the fact. The pipeline never reads it to decide what to do: that
decision relies only on state committed to the database, because a journal line and a database
commit are not atomic with each other.
"""

import json
import os
from datetime import UTC, datetime
from pathlib import Path


class Journal:
    def __init__(self, path: Path, attempt: int, context: dict | None = None) -> None:
        self._path = path
        self._context = {**(context or {}), "attempt": attempt}

    def append(self, entry: dict) -> None:
        line = {"at": datetime.now(UTC).isoformat(), **self._context, **entry}
        with self._path.open("a") as handle:
            handle.write(json.dumps(line, default=str) + "\n")
            handle.flush()
            os.fsync(handle.fileno())  # the next thing to happen may be a SIGKILL


def read_journal(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
