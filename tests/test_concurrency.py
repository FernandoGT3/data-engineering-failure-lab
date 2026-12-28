"""Independent experiments at the same time, and readers next to a writer."""

import subprocess
import sys
import threading
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from pathlib import Path

import pytest

from failure_lab.control import publish
from failure_lab.database import connect
from failure_lab.experiment import ExperimentConfig, experiment_id, prepare
from failure_lab.journal import read_journal
from failure_lab.runner import advance, create_run, run_experiment
from failure_lab.validation import read_state

CONFIGS = [
    ExperimentConfig("healthy", "resilient", source="fixture"),
    ExperimentConfig("duplicate-batch", "baseline", source="fixture"),
    ExperimentConfig("duplicate-batch", "resilient", source="fixture"),
    ExperimentConfig("late-events", "arrival-order", source="fixture"),
    ExperimentConfig("partial-write", "resilient", source="fixture"),
    ExperimentConfig("healthy", "resilient", seed=7, orders=8, batches=3),
]


def _comparable(record):
    fields = ("experiment_id", "integrity_status", "expected", "observed", "divergence_counts")
    return {f: record[f] for f in fields} | {
        "states": [o["state_sha256"] for o in record["observations"]]
    }


def _assert_isolated(records, artifacts_dir):
    assert len({r["run_id"] for r in records}) == len(records)
    assert len(list((artifacts_dir / "runs").iterdir())) == len(records)
    for config, record in zip(CONFIGS, records, strict=True):
        run_dir = artifacts_dir / "runs" / record["run_id"]
        assert record["execution_status"] == "succeeded", record["error"]
        assert record["experiment_id"] == experiment_id(prepare(config))
        assert {e["run_id"] for e in read_journal(run_dir / "journal.jsonl")} == {record["run_id"]}
        assert (run_dir / "dbt" / "logs" / "dbt.log").exists()
        schemas = _schemas(run_dir / "lab.duckdb")
        assert (config.strategy.replace("-", "_")) in schemas
        assert not schemas & ({"baseline", "resilient", "arrival_order"} - _own(config))


def _own(config):
    return {config.strategy.replace("-", "_")}


def _schemas(database):
    with connect(database) as connection:
        rows = connection.execute("select schema_name from information_schema.schemata").fetchall()
    return {name for (name,) in rows}


def test_experiments_in_parallel_processes_give_the_same_results_as_one_by_one(tmp_path):
    with ProcessPoolExecutor(3, mp_context=get_context("spawn")) as pool:
        together = list(pool.map(run_experiment, CONFIGS, [tmp_path / "together"] * len(CONFIGS)))
    one_by_one = [run_experiment(c, tmp_path / "alone") for c in CONFIGS]
    _assert_isolated(together, tmp_path / "together")
    assert [_comparable(r) for r in together] == [_comparable(r) for r in one_by_one]


def test_experiments_in_threads_of_one_process_do_not_share_dbt_state(tmp_path):
    configs = [*CONFIGS[:4], CONFIGS[5]]
    barrier, records = threading.Barrier(len(configs)), {}

    def work(position):
        barrier.wait()
        records[position] = run_experiment(configs[position], tmp_path)

    threads = [threading.Thread(target=work, args=(i,)) for i in range(len(configs))]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    for position, config in enumerate(configs):
        record = records[position]
        assert record["integrity_status"] == record["expected_integrity_status"], record["error"]
        assert record["experiment_id"] == experiment_id(prepare(config))


def test_a_reader_never_sees_a_publication_that_is_not_committed(tmp_path):
    run_dir = create_run(CONFIGS[0], tmp_path)
    advance(run_dir)
    database = run_dir / "lab.duckdb"
    seen = []

    def look():
        with connect(database) as reader:
            revenue = "select sum(revenue_cents) from published.daily_revenue"
            generation = "select max(generation) from control.publications"
            seen.append(
                (
                    reader.execute(revenue).fetchone()[0],
                    reader.execute(generation).fetchone()[0],
                )
            )

    look()
    with connect(database) as writer:
        writer.execute("update resilient.daily_revenue set revenue_cents = 0")
    publish(database, before_commit=look)  # everything is written, nothing is committed
    look()
    assert seen == [(seen[0][0], 3), (seen[0][0], 3), (0, 4)]
    assert seen[0][0] > 0


def test_another_process_is_refused_by_duckdb_while_a_writer_is_connected(tmp_path):
    """A refusal, not a wrong answer. This is why the history never opens a run's database."""
    run_dir = create_run(CONFIGS[0], tmp_path)
    advance(run_dir)
    code = "import duckdb, sys; duckdb.connect(sys.argv[1], read_only=True)"
    command = [sys.executable, "-c", code, str(run_dir / "lab.duckdb")]
    with connect(run_dir / "lab.duckdb"):
        refused = subprocess.run(command, capture_output=True, text=True)
    assert refused.returncode != 0
    assert "lock" in refused.stderr.lower()
    assert subprocess.run(command, capture_output=True).returncode == 0


@pytest.mark.parametrize("strategy", ["baseline", "resilient"])
def test_no_connection_outlives_an_experiment(tmp_path, strategy):
    record = run_experiment(ExperimentConfig("healthy", strategy, source="fixture"), tmp_path)
    database = tmp_path / "runs" / record["run_id"] / "lab.duckdb"
    descriptors = [p.resolve() for p in Path("/proc/self/fd").iterdir()]
    assert database.resolve() not in descriptors
    assert read_state(database, "published" if strategy == "resilient" else strategy)
