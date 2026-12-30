"""What every experiment needs: a table of its own, real processes, and a look at both."""

import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path

from sqlalchemy import text

from failure_lab.lakehouse import catalogs
from failure_lab.lakehouse.inspection import Inspection
from failure_lab.lakehouse.workload import Operation
from failure_lab.lakehouse.writer import URI_VARIABLE

SECONDS = 120  # when to give up waiting for a process
KILLED = -signal.SIGKILL


class ExperimentError(RuntimeError):
    """The experiment itself went wrong. It says nothing about the strategy."""


class Process:
    """A process of the lab, seen from outside."""

    def __init__(self, stage: "Stage", module: str, config: dict, port: int | None = None) -> None:
        self.name, self.attempt = config["writer"], config["attempt"]
        path = stage.directory / f"{self.name}-{self.attempt}.json"
        path.write_text(json.dumps(config, indent=2) + "\n")
        self._log = path.with_suffix(".log")
        address = catalogs.uri(stage.kind, stage.directory, port or catalogs.PORT)
        command = [sys.executable, "-W", "ignore", "-m", f"failure_lab.lakehouse.{module}"]
        with self._log.open("w") as log:
            self._process = subprocess.Popen(
                [*command, str(path)],
                env={**os.environ, URI_VARIABLE: address},
                stdout=log,
                stderr=subprocess.STDOUT,
            )

    @property
    def running(self) -> bool:
        return self._process.poll() is None

    def wait_until_frozen(self) -> None:
        """Until the kernel says that the whole process is stopped."""
        stat = Path(f"/proc/{self._process.pid}/stat")

        def stopped() -> bool:
            if not self.running:
                raise ExperimentError(f"{self.name} ended before it was stopped: {self.output()}")
            return stat.read_text().rpartition(")")[2].split()[0] == "T"

        wait_until(f"{self.name} is stopped", stopped)

    def go_on(self) -> None:
        self._process.send_signal(signal.SIGCONT)

    def kill(self) -> None:
        self._process.kill()

    def finish(self) -> int:
        try:
            return self._process.wait(SECONDS)
        finally:
            self._process.kill()

    def output(self) -> str:
        return self._log.read_text()[-2000:]


class Stage:
    """A table, a catalog entry and a directory of its own."""

    def __init__(
        self, title: str, strategy: str, kind: str, root: Path, properties: dict[str, str]
    ) -> None:
        self.strategy_name, self.kind = strategy, kind
        self.directory = root / title
        self.directory.mkdir(parents=True)
        self.name = f"{root.name}.{title.replace('--', '.')}"
        self.journal = self.directory / "journal.jsonl"
        self.catalog = catalogs.prepare(self.name, kind, self.directory, properties)
        self.luck = title  # so that an experiment has the same pauses each time
        self.attempts: list[dict] = []
        self.looks: list[dict] = []
        self.reads: list[dict] = []
        self.problems: list[str] = []  # why this was not the experiment that it was meant to be
        self.differs: set[str] = set()  # what it breaks on purpose, see crosscheck.py
        # The experiment has found out by itself that there cannot be a second reading, and why.
        self.unreadable: str | None = None
        self.started = time.monotonic()

    def start(
        self,
        name: str,
        operations: Sequence[Operation],
        strike: dict | None = None,
        port: int | None = None,
        register: bool = False,
        strategy: str | None = None,
    ) -> Process:
        """A writer."""
        return self.launch(
            "writer",
            name,
            {
                "strategy": strategy or self.strategy_name,
                "register": register,
                "luck": self.luck,
                "marks": str(self.directory / f"marks-{name}.json"),
                "strike": strike,
                "operations": [operation.as_dict() for operation in operations],
            },
            port,
        )

    def launch(self, module: str, name: str, config: dict, port: int | None = None) -> Process:
        attempt = 1 + sum(attempt["writer"] == name for attempt in self.attempts)
        self.attempts.append({"writer": name, "attempt": attempt, "exit_code": None})
        about = {
            "writer": name,
            "attempt": attempt,
            "catalog": self.name,
            "warehouse": catalogs.warehouse(self.directory),
            "journal": str(self.journal),
        }
        return Process(self, module, about | config, port)

    def finish(self, process: Process) -> int:
        code = process.finish()
        key = {"writer": process.name, "attempt": process.attempt}
        next(a for a in self.attempts if key.items() <= a.items())["exit_code"] = code
        return code

    def inspect(self) -> Inspection:
        """Through the catalog's own table, so that PyIceberg cannot hide what is there."""
        with self.catalog.engine.connect() as db:
            found = db.execute(
                text("select metadata_location from iceberg_tables where catalog_name = :name"),
                {"name": self.name},
            )
            return Inspection(found.scalar_one())

    def look(self, label: str) -> dict:
        self.looks.append(self.inspect().look(label))
        return self.looks[-1]

    def check(self, what: str, true: bool) -> None:
        if not true:
            self.problems.append(what)


def wait_until(what: str, condition, seconds: float = SECONDS) -> None:
    """Wait for something that can be observed. Time only decides when to give up."""
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            raise ExperimentError(f"gave up after {seconds:.0f} s waiting until {what}")
        time.sleep(0.02)
