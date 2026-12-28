"""Executes an experiment in its own directory and records what happened.

An experiment is created once (``create_run``) and then advanced (``advance``) until every stage of
its scenario is done. Whoever advances it holds the run's lock. What was already done is read from
the directory, so another process can continue an experiment whose previous process died.

Two kinds of supervision:

* ``isolate=True``: the lab itself restarts the pipeline, in a child process per attempt when the
  scenario kills it. This is what the command line does.
* ``isolate=False``: an orchestrator does. The attempt runs right here, so an injected fault really
  kills or fails the caller, and only the caller's supervisor can bring the experiment back.
"""

import json
import os
import platform
import secrets
import signal
import time
from collections import Counter
from collections.abc import Sequence
from dataclasses import asdict
from datetime import UTC, date, datetime
from importlib.metadata import version
from pathlib import Path

from failure_lab.attempt import EXIT_INJECTED, run_in_new_process
from failure_lab.domain import Delivery
from failure_lab.expectations import write_calendar
from failure_lab.experiment import (
    SCENARIO_OPTIONS,
    Experiment,
    ExperimentConfig,
    experiment_id,
    prepare,
)
from failure_lab.interruption import InjectedFault
from failure_lab.journal import Journal, read_journal
from failure_lab.live import read_clock, start_clock
from failure_lab.locking import RunLock
from failure_lab.metrics import detection, has_layers, layer_state, measure
from failure_lab.observation import observe
from failure_lab.paths import DEFAULT_ARTIFACTS_DIR
from failure_lab.pipeline import (
    DATA_ERRORS,
    check_conflicts,
    check_expectations,
    consumer_schema,
    run_pipeline,
)
from failure_lab.scenarios import SCENARIOS, Stage, expected_execution, expected_integrity
from failure_lab.transform import StateRejected, probe_with_dbt_tests, unit_test_models
from failure_lab.validation import RELATIONS, State, compare_states, read_state, summarize

__all__ = [
    "SCENARIO_OPTIONS",
    "AttemptFailed",
    "ExperimentConfig",
    "advance",
    "create_run",
    "experiment_id",
    "load_experiment",
    "prepare",
    "run_experiment",
]

RESULT_SCHEMA_VERSION = 5
MAX_RECORDED_DIVERGENCES = 50


class AttemptFailed(RuntimeError):
    """An attempt ended in a way that the scenario did not ask for."""


def run_experiment(config: ExperimentConfig, artifacts_dir: Path = DEFAULT_ARTIFACTS_DIR) -> dict:
    """Run one experiment and return its record, which is also saved as ``result.json``."""
    return advance(create_run(config, artifacts_dir))


def create_run(
    config: ExperimentConfig, artifacts_dir: Path = DEFAULT_ARTIFACTS_DIR, live: bool = False
) -> Path:
    """Create the directory of a new experiment, with everything decided before it starts."""
    experiment = prepare(config)
    if live and any(stage.interruption for stage in experiment.stages):
        raise ValueError(f"{config.scenario} cannot be driven by a clock")
    started_at = datetime.now(UTC)
    run_id = (
        f"{started_at:%Y%m%dT%H%M%SZ}-{config.scenario}-{config.strategy}-{secrets.token_hex(3)}"
    )
    run_dir = artifacts_dir / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=False)  # never reuse another run's directory
    _write_json(run_dir / "config.json", asdict(config))
    _write_json(run_dir / "expected_state.json", _labelled(experiment.truth))
    write_calendar(run_dir, experiment.calendar)
    if live:
        start_clock(run_dir)
    # Last, because a directory without it is not a run that can be advanced.
    _write_json(
        run_dir / "progress.json",
        {
            "started_at": started_at.isoformat(),
            "environment": {
                "python": platform.python_version(),
                **{name: version(name) for name in ("duckdb", "dbt-core", "dbt-duckdb")},
            },
            "attempts": [],
            "observations": [],
            "visible_days": None,
            "as_of": None,
            "error": None,
        },
    )
    return run_dir


def load_experiment(run_dir: Path) -> tuple[ExperimentConfig, Experiment]:
    config = ExperimentConfig(**json.loads((run_dir / "config.json").read_text()))
    return config, prepare(config)


def advance(
    run_dir: Path,
    *,
    isolate: bool = True,
    context: dict | None = None,
) -> dict:
    """Do whatever is left of an experiment, or is due by its clock, and return its record.

    Raises ``RunLocked`` if another process is working on this run. With ``isolate=False``, a failed
    attempt is recorded and then raised.
    """
    if not (run_dir / "progress.json").exists():
        raise ValueError(f"{run_dir.name} is not a run that can be advanced")
    if (run_dir / "pruned.json").exists():
        raise ValueError(f"the data of {run_dir.name} was pruned: run the experiment again")
    with RunLock(run_dir) as lock:
        return _Session(run_dir, isolate, context or {}, lock).advance()


class _Session:
    """One process working on one run, for as long as it holds the lock."""

    def __init__(self, run_dir: Path, isolate: bool, context: dict, lock: RunLock) -> None:
        self.run_dir, self.isolate, self.context, self.lock = run_dir, isolate, context, lock
        self.config, self.experiment = load_experiment(run_dir)
        self.progress = json.loads((run_dir / "progress.json").read_text())
        self.attempts: list[dict] = self.progress["attempts"]
        self.observations: list[dict] = self.progress["observations"]
        self.database = run_dir / "lab.duckdb"
        self.observed: State | None = None
        self.clock = read_clock(run_dir)

    def advance(self) -> dict:
        self._close_abandoned_attempt()
        while (stage := self._next_stage()) is not None:
            try:
                self._run_stage(stage)
            except Exception as error:
                # An operational failure is a result, not a crash of the lab.
                self.progress["error"] = f"{type(error).__name__}: {error}"
                self._save()
                if not self.isolate:
                    raise
                break
        return self._save()

    def _next_stage(self) -> Stage | None:
        if self.clock is not None:
            if self.clock.isoformat() == self.progress["as_of"]:
                return None
            received = sum(d.received_at <= self.clock for d in self.experiment.deliveries)
            last = self.clock >= self.experiment.stages[-1].as_of
            return Stage(f"at {self.clock:%d %H:%M}", received, self.clock, recovers=last)
        done = sum(a["as_planned"] for a in self.attempts)
        return next(iter(self.experiment.stages[done:]), None)

    def _is_finished(self) -> bool:
        end = self.experiment.stages[-1].as_of
        return self._next_stage() is None and (self.clock is None or self.clock >= end)

    def _run_stage(self, stage: Stage) -> None:
        """Run one attempt. Raises unless it ended the way the stage says it should."""
        number = len(self.attempts) + 1
        # A scenario with an interruption runs every attempt in a new process, as a restart would.
        isolated = self.isolate and any(s.interruption for s in self.experiment.stages)
        attempt = {
            "attempt": number,
            "label": stage.label,
            "isolated_process": isolated,
            "started_at": _now(),
            "recovers": stage.recovers,
            "context": self.context,
            "outcome": None,
            "as_planned": False,
        }
        self.attempts.append(attempt)
        self.progress["error"] = None
        self._save_progress()  # before anything can go wrong: this process may not survive
        planned_failure = None
        clock = time.perf_counter()
        journal = Journal(self.run_dir / "journal.jsonl", number, self._correlation())
        try:
            if isolated:
                attempt["outcome"] = _run_isolated(
                    self.run_dir, number, stage, self._correlation(), self.lock.fd
                )
            else:
                journal.append({"step": "attempt-started", "label": stage.label})
                perform(self.run_dir, self.config, self.experiment, stage, journal)
                attempt["outcome"] = "completed"
        except InjectedFault:
            attempt["outcome"] = "raised"
            self._close(attempt, stage, time.perf_counter() - clock)
            raise
        except Exception as error:
            attempt["outcome"] = "failed"
            attempt["error"] = f"{type(error).__name__}: {error}"
            if not (stage.may_fail and isinstance(error, DATA_ERRORS)):
                raise
            planned_failure = error
        finally:
            attempt.setdefault("ended_at", _now())
            attempt.setdefault("duration_seconds", round(time.perf_counter() - clock, 3))
            attempt["last_step"] = self._last_step(number)
            journal.append({"step": "attempt-ended", "outcome": attempt["outcome"]})
        self._close(attempt, stage, refused=planned_failure is not None)
        # An orchestrator has to see the failure. The lab, as its own supervisor, already has.
        if planned_failure and not self.isolate:
            raise planned_failure

    def _close(
        self, attempt: dict, stage: Stage, duration: float | None = None, refused: bool = False
    ) -> None:
        """Check how an attempt ended, and observe what it left for consumers to see."""
        attempt.setdefault("ended_at", _now())
        if duration is not None:
            attempt["duration_seconds"] = round(duration, 3)
        wanted = "completed"
        if stage.interruption:
            wanted = "killed" if stage.interruption.mode == "kill" else "raised"
        attempt["as_planned"] = attempt["outcome"] == wanted or (
            stage.may_complete and attempt["outcome"] == "completed"
        )
        attempt["as_planned"] |= refused
        if not attempt["as_planned"]:
            raise AttemptFailed(
                f"attempt {attempt['attempt']} {attempt['outcome']}, but should have been {wanted}"
            )
        self.progress["as_of"] = stage.as_of.isoformat()
        self._observe(attempt, stage.label)

    def _close_abandoned_attempt(self) -> None:
        """Finish the record of an attempt whose process, and supervisor, disappeared.

        Holding the lock proves that nobody is working on it any more.
        """
        if not self.attempts or self.attempts[-1]["outcome"] is not None:
            return
        attempt = self.attempts[-1]
        steps = [e for e in self._journal() if e["attempt"] == attempt["attempt"]]
        started = datetime.fromisoformat(attempt["started_at"])
        last_sign = datetime.fromisoformat(steps[-1]["at"]) if steps else started
        attempt["ended_at"] = _now()  # when somebody noticed
        attempt["duration_seconds"] = round((last_sign - started).total_seconds(), 3)
        attempt["last_step"] = self._last_step(attempt["attempt"])
        planned = any(e["step"] == "fault-injected" for e in steps)
        attempt["outcome"] = "killed" if planned else "abandoned"
        Journal(self.run_dir / "journal.jsonl", attempt["attempt"], self._correlation()).append(
            {"step": "attempt-ended", "outcome": attempt["outcome"], "noticed_afterwards": True}
        )
        attempt["as_planned"] = planned
        if has_layers(self.database, self.config.strategy):  # otherwise there is nothing to see
            self._observe(attempt, attempt["label"] if planned else "after unplanned interruption")
        self._save()

    def _observe(self, attempt: dict, label: str) -> None:
        self.observed = read_state(self.database, consumer_schema(self.config.strategy))
        layers = layer_state(self.database, self.config.strategy)
        days = {str(row[0]): json.loads(json.dumps(row, default=str)) for row in self._days()}
        self.observations.append(
            {
                "label": label,
                "attempt": attempt["attempt"],
                **observe(
                    self.observed, self._received(), len(self.experiment.truth["order_events"])
                ),
                "revised_days": _revised_days(self.progress["visible_days"], days),
                "layers": layers,
                "dbt_tests": _probe(self.run_dir, self.config.strategy, layers),
                **self._unit_tests(attempt),
            }
        )
        self.progress["visible_days"] = days

    def _unit_tests(self, attempt: dict) -> dict:
        """For F06: would testing the deployed code have stopped the deployment?"""
        done = sum(a["as_planned"] for a in self.attempts if a is not attempt)
        stage = next(iter(self.experiment.stages[done:]), None)
        if stage is None or stage.regression is None:
            return {}
        key = stage.regression.update_key
        tests = unit_test_models(self.database, self.config.strategy, key, self.run_dir / "dbt")
        return {"dbt_unit_tests": tests}

    def _days(self) -> list[tuple]:
        return self.observed["daily_revenue"]

    def _save_progress(self) -> None:
        _write_json(self.run_dir / "progress.json", self.progress)

    def _save(self) -> dict:
        self._save_progress()
        record = self._record()
        _write_json(self.run_dir / "result.json", record)
        return record

    def _record(self) -> dict:
        config, experiment, attempts = self.config, self.experiment, self.attempts
        expected, journal = experiment.truth, self._journal()
        # A scenario can be over because its pipeline cannot go on. Its data is judged all the same.
        stopped = attempts[-1] if attempts and attempts[-1]["outcome"] == "failed" else None
        finished = self._is_finished() and (stopped is not None or not self.progress["error"])
        if stopped or self.progress["error"]:
            status = "failed"
        else:
            status = "succeeded" if finished else "in_progress"
        record = {
            "result_schema_version": RESULT_SCHEMA_VERSION,
            "run_id": self.run_dir.name,
            "experiment_id": experiment_id(experiment),
            "scenario": config.scenario,
            "incident": SCENARIOS[config.scenario].incident,
            "strategy": config.strategy,
            "seed": experiment.resolved["seed"],
            "config": experiment.resolved,
            "environment": self.progress["environment"],
            "started_at": self.progress["started_at"],
            "deliveries": _completed_deliveries(journal),
            "execution_status": status,
            "integrity_status": "not_evaluated",
            "expected_integrity_status": expected_integrity(
                config.scenario, config.strategy, experiment.resolved, len(experiment.deliveries)
            ),
            "expected_execution_status": expected_execution(
                config.scenario, config.strategy, experiment.resolved
            ),
            "error": self.progress["error"] or (stopped and stopped["error"]),
            "duration_seconds": round(sum(a["duration_seconds"] for a in attempts), 3),
            "expected": summarize(expected),
            "observed": None,
            "divergence_counts": {},
            "divergences": [],
            "attempts": attempts,
            "observations": self.observations,
            "containment": "not_evaluated",
            "recovery": "not_evaluated",
            "expectations": _last_expectations(journal),
            "conflicts": _last_conflicts(journal),
            "detection": {},
            "metrics": {},
        }
        if self.observations:
            contained = all(o["consistent"] for o in self.observations)
            record["containment"] = "contained" if contained else "exposed"
        if not finished:
            return record

        if self.observed is None:  # this process had nothing left to do
            self.observed = read_state(self.database, consumer_schema(config.strategy))
        divergences = compare_states(expected, self.observed)
        record["integrity_status"] = "violated" if divergences else "conformant"
        record["observed"] = summarize(self.observed)
        record["divergence_counts"] = dict(
            sorted(Counter(f"{d.relation}.{d.kind}" for d in divergences).items())
        )
        record["divergences"] = [asdict(d) for d in divergences[:MAX_RECORDED_DIVERGENCES]]
        record["recovery"] = (
            "not_applicable" if len(attempts) == 1 else "failed" if divergences else "succeeded"
        )
        record["detection"] = detection(journal, attempts, self.observations)
        record["metrics"] = measure(self.database, config.strategy, journal, attempts)
        _write_json(self.run_dir / "observed_state.json", _labelled(self.observed))
        return record

    def _correlation(self) -> dict:
        return {"run_id": self.run_dir.name, **self.context}

    def _journal(self) -> list[dict]:
        return read_journal(self.run_dir / "journal.jsonl")

    def _last_step(self, attempt: int) -> dict | None:
        steps = [
            e
            for e in self._journal()
            if e["attempt"] == attempt and not e["step"].startswith("attempt-")
        ]
        if not steps:
            return None
        return {
            k: v for k, v in steps[-1].items() if k in ("step", "delivery_seq", "point", "mode")
        }

    def _received(self) -> list[Delivery]:
        """The deliveries that had reached the landing zone when the last attempt ended."""
        seen = {e["delivery_seq"] for e in self._journal() if e["step"] == "received"}
        return [d for d in self.experiment.deliveries if d.delivery_seq in seen]


def perform(
    run_dir: Path, config: ExperimentConfig, experiment: Experiment, stage: Stage, journal
) -> None:
    """What one attempt does, in whichever process it runs."""
    deliveries: Sequence[Delivery] = experiment.deliveries[: stage.upto]
    try:
        run_pipeline(
            run_dir, config.strategy, deliveries, journal, stage.interruption, stage.regression
        )
    except StateRejected:
        # The rejection must not hide that events contradict each other, which may be its cause.
        check_conflicts(run_dir, journal)
        raise
    if config.strategy == "resilient":
        check_conflicts(run_dir, journal)
        check_expectations(run_dir, stage.as_of, journal)


def _run_isolated(run_dir: Path, number: int, stage: Stage, context: dict, lock_fd: int) -> str:
    code = run_in_new_process(run_dir, number, stage, context, lock_fd)
    if code == 0:
        return "completed"
    if code == EXIT_INJECTED:
        return "raised"
    if code == -signal.SIGKILL:
        return "killed"
    log = (run_dir / f"attempt-{number}.log").read_text()
    raise AttemptFailed(f"exit code {code}: {log[-500:]}")


def _probe(run_dir: Path, strategy: str, layers: dict) -> list[dict] | None:
    """The dbt tests of a control. The resilient pipeline runs its own before publishing."""
    if strategy == "resilient":
        return None
    return probe_with_dbt_tests(
        run_dir / "lab.duckdb", strategy, max(layers["bronze"], default=0), run_dir / "dbt"
    )


def _revised_days(previous: dict[str, list] | None, current: dict[str, list]) -> list[date]:
    """Days whose indicators consumers had already seen, and that now have other values."""
    if previous is None:
        return []
    return sorted(
        date.fromisoformat(day)
        for day in previous.keys() & current.keys()
        if previous[day] != current[day]
    )


def _last_expectations(journal: list[dict]) -> dict:
    """Every announced batch, as of the last time it was checked. Empty if nobody ever checked."""
    checks = [e for e in journal if e["step"] == "expectations-checked"]
    return {"as_of": checks[-1]["now"], "batches": checks[-1]["batches"]} if checks else {}


def _last_conflicts(journal: list[dict]) -> dict | None:
    """What the pipeline last said about its quarantine. ``None`` if it never looked at one."""
    checks = [e for e in journal if e["step"] == "conflicts-checked"]
    fields = ("events", "versions", "orders", "kinds", "deliveries", "listed")
    return {field: checks[-1][field] for field in fields} if checks else None


def _completed_deliveries(journal: list[dict]) -> list[dict]:
    completed = {e["delivery_seq"] for e in journal if e["step"] == "completed"}
    described = {}
    for entry in journal:
        if entry["step"] == "received" and entry["delivery_seq"] in completed:
            details = {k: entry[k] for k in _DELIVERY_FIELDS}
            described.setdefault(entry["delivery_seq"], details)
        elif entry["step"] == "verified" and entry["delivery_seq"] in described:
            described[entry["delivery_seq"]] |= {
                "verdict": entry["verdict"],
                "reasons": entry["reasons"],
            }
    return [described[seq] for seq in sorted(described)]


_DELIVERY_FIELDS = (
    "delivery_seq",
    "batch_id",
    "received_at",
    "injected_fault",
    "rows",
    "content_sha256",
    "file",
    "file_sha256",
)


def _labelled(state: State) -> dict:
    return {
        name: [
            dict(zip(RELATIONS[name].columns, row, strict=True)) for row in sorted(rows, key=str)
        ]
        for name, rows in state.items()
    }


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _write_json(path: Path, content: dict) -> None:
    """Replace the file atomically: a reader sees the old content or the new one, never half."""
    temporary = path.with_name(f".{path.name}.tmp")
    temporary.write_text(json.dumps(content, indent=2, default=str) + "\n")
    os.replace(temporary, path)
