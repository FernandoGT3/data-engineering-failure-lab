import json
import os
import signal
import subprocess
import sys
import threading
import time

import pytest

from failure_lab import runner
from failure_lab.experiment import ExperimentConfig
from failure_lab.journal import read_journal
from failure_lab.locking import RunLock, RunLocked, is_locked
from failure_lab.runner import advance, create_run

HEALTHY = ExperimentConfig("healthy", "resilient", source="fixture")
KILLED = ExperimentConfig("partial-write", "resilient", source="fixture")

# Holds the lock until its standard input is closed, or until it is killed.
HOLDER = """
import sys, pathlib
from failure_lab.locking import RunLock
with RunLock(pathlib.Path(sys.argv[1])):
    print("locked", flush=True)
    sys.stdin.read()
"""

# A supervisor whose child stops inside the attempt until the test says "go".
SUPERVISOR = """
import pathlib, sys
from failure_lab import pipeline
from failure_lab.runner import advance

def paused_process(*args, real=pipeline._process_resiliently):
    print("child", __import__("os").getpid(), file=open(pathlib.Path(sys.argv[1]) / "child", "w"))
    open(pathlib.Path(sys.argv[1]) / "gate").read()  # a FIFO: blocks until the test opens it
    real(*args)

if __name__ == "__main__":
    advance(pathlib.Path(sys.argv[1]))
else:  # re-imported by the forked child
    pipeline._process_resiliently = paused_process
"""


def _spawn(code, run_dir, **options):
    return subprocess.Popen([sys.executable, "-c", code, str(run_dir)], text=True, **options)


def _hold(run_dir):
    holder = _spawn(HOLDER, run_dir, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    assert holder.stdout.readline() == "locked\n"
    return holder


def _wait_for(condition, timeout=180):
    """The limit is generous: right after an installation, importing dbt can take half a minute."""
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "the condition never became true"
        time.sleep(0.02)


def test_a_second_writer_is_refused_and_changes_nothing(tmp_path):
    run_dir = create_run(HEALTHY, tmp_path)
    holder = _hold(run_dir)
    before = {p: p.read_bytes() for p in run_dir.rglob("*") if p.is_file()}

    with pytest.raises(RunLocked, match=f'"pid": {holder.pid}'):
        advance(run_dir)

    assert {p: p.read_bytes() for p in run_dir.rglob("*") if p.is_file()} == before
    holder.communicate("")
    assert advance(run_dir)["integrity_status"] == "conformant"


def test_the_lock_of_a_killed_process_is_released(tmp_path):
    run_dir = create_run(HEALTHY, tmp_path)
    holder = _hold(run_dir)
    assert is_locked(run_dir)
    holder.kill()
    assert holder.wait() == -signal.SIGKILL
    assert not is_locked(run_dir)
    with RunLock(run_dir):
        assert is_locked(run_dir)
    assert not is_locked(run_dir)


def test_two_threads_of_one_process_exclude_each_other_too(tmp_path):
    run_dir = create_run(HEALTHY, tmp_path)
    with RunLock(run_dir), pytest.raises(RunLocked):
        advance(run_dir)


def test_the_run_stays_locked_while_an_orphaned_child_is_still_working(tmp_path):
    run_dir = create_run(KILLED, tmp_path)
    os.mkfifo(run_dir / "gate")
    script = run_dir / "supervisor.py"
    script.write_text(SUPERVISOR)
    supervisor = subprocess.Popen([sys.executable, str(script), str(run_dir)])
    try:
        _wait_for(lambda: (run_dir / "child").exists() and (run_dir / "child").read_text())
    except AssertionError:
        supervisor.terminate()
        raise
    child = int((run_dir / "child").read_text().split()[1])

    supervisor.kill()
    supervisor.wait()
    os.kill(child, 0)  # still alive, stopped in the middle of the attempt
    assert is_locked(run_dir)
    with pytest.raises(RunLocked):
        advance(run_dir)

    os.kill(child, signal.SIGKILL)
    _wait_for(lambda: not is_locked(run_dir))
    record = advance(run_dir)
    assert record["integrity_status"] == "conformant"
    assert record["attempts"][0]["outcome"] == "abandoned"
    assert record["observations"][0]["label"] == "after unplanned interruption"
    assert record["recovery"] == "succeeded"


def test_simultaneous_resumes_have_the_effect_of_one(tmp_path):
    run_dir = create_run(HEALTHY, tmp_path)
    barrier, outcomes = threading.Barrier(4), []

    def resume():
        barrier.wait()
        try:
            outcomes.append(advance(run_dir)["integrity_status"])
        except RunLocked:
            outcomes.append("refused")

    threads = [threading.Thread(target=resume) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert "conformant" in outcomes
    assert set(outcomes) <= {"conformant", "refused"}
    journal = read_journal(run_dir / "journal.jsonl")
    assert [e["generation"] for e in journal if e["step"] == "published"] == [1, 2, 3]
    assert sum(e["step"] == "attempt-started" for e in journal) == 1


def test_an_unexpected_failure_can_be_resumed_from_the_persisted_state(tmp_path, monkeypatch):
    run_dir = create_run(HEALTHY, tmp_path)
    real = runner.perform

    def fail_after_two(run_dir, config, experiment, stage, journal):
        real(run_dir, config, experiment, _first(stage, 2), journal)
        raise RuntimeError("the machine went away")

    monkeypatch.setattr(runner, "perform", fail_after_two)
    assert advance(run_dir)["execution_status"] == "failed"
    monkeypatch.setattr(runner, "perform", real)
    record = advance(run_dir)

    assert record["execution_status"] == "succeeded"
    assert record["integrity_status"] == "conformant"
    assert [a["outcome"] for a in record["attempts"]] == ["failed", "completed"]
    skipped = [e for e in read_journal(run_dir / "journal.jsonl") if e["step"] == "skipped"]
    assert [e["delivery_seq"] for e in skipped] == [1, 2]
    assert advance(run_dir) == json.loads(json.dumps(record, default=str))  # nothing left to do


def _first(stage, upto):
    return type(stage)(stage.label, upto, stage.as_of)
