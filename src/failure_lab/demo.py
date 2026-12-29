"""Runs a set of experiments that shows everything the Explorer can show, and builds it."""

from pathlib import Path

from failure_lab.evaluation import evaluate
from failure_lab.experiment import ExperimentConfig
from failure_lab.report import build_report
from failure_lab.runner import create_run, run_experiment
from failure_lab.scenarios import SCENARIOS

# With this seed, later updates repair the damage of the wrong key before anybody corrects it. The
# hypothesis is refuted for one strategy, and the demo shows that instead of hiding it.
SELF_HEALING = {"seed": 255, "update_key": "order-date-replace"}


def build_demo(
    artifacts_dir: Path, output: Path, jobs: int, streaming_dir: Path | None = None
) -> tuple[Path, int, list[str]]:
    """Returns the first page, the number of runs, and the runs that contradict the documentation.

    The report contains only the runs made now, so earlier demos are neither shown nor removed. The
    streaming runs need Docker, and are not made here: ``streaming_dir`` has them already, all 92.
    """
    if streaming_dir is not None:
        from failure_lab.streaming.evidence import collect, undocumented

        if problems := undocumented(collect(streaming_dir, matrix_only=True)[0]):
            raise ValueError(f"the streaming matrix cannot be shown: {'; '.join(problems)}")
    _, rows = evaluate({}, artifacts_dir, jobs)
    healed = [
        run_experiment(ExperimentConfig("wrong-update-key", s, **SELF_HEALING), artifacts_dir)
        for s in SCENARIOS["wrong-update-key"].compared
    ]
    waiting = create_run(ExperimentConfig("missing-delivery", "resilient"), artifacts_dir, True)
    run_ids = [*(r["run_id"] for r in [*rows, *healed]), waiting.name]
    page, count = build_report(
        artifacts_dir, output, run_ids, "the runs of the public demo", streaming_dir, True
    )
    unexpected = [r["run_id"] for r in rows if not r["hypothesis_held"]]
    unexpected += [r["run_id"] for r in healed if r["integrity_status"] != "conformant"]
    return page, count, unexpected
