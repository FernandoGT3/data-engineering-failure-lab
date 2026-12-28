"""Child process that runs one attempt, so that killing it is a real process death.

Usage: python -m failure_lab.attempt RUN_DIR ATTEMPT_NUMBER
"""

import json
import sys
from pathlib import Path

from failure_lab.interruption import InjectedFault, Interruption
from failure_lab.journal import Journal
from failure_lab.pipeline import run_pipeline

EXIT_INJECTED = 70


def main() -> int:
    from failure_lab.runner import ExperimentConfig, prepare

    run_dir, attempt = Path(sys.argv[1]), int(sys.argv[2])
    config = ExperimentConfig(**json.loads((run_dir / "config.json").read_text()))
    plan = prepare(config)
    stage = plan.stages[attempt - 1]
    interruption: Interruption | None = stage.interruption
    journal = Journal(run_dir / "journal.jsonl", attempt)
    try:
        run_pipeline(run_dir, config.strategy, plan.deliveries[: stage.upto], journal, interruption)
    except InjectedFault as fault:
        print(f"injected fault: {fault}", file=sys.stderr)
        return EXIT_INJECTED
    return 0


if __name__ == "__main__":
    sys.exit(main())
