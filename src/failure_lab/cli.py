"""Command line interface.

Exit codes:

0. The state is correct (``run``), or every hypothesis held (``compare``, ``evaluate``).
1. The pipeline failed to execute.
2. Invalid usage.
3. The pipeline executed, but the state is wrong (``run``) or a hypothesis was refuted.
"""

import argparse
import sys
from pathlib import Path

from failure_lab.evaluation import as_markdown, evaluate
from failure_lab.experiment import SCENARIO_OPTIONS, ExperimentConfig
from failure_lab.faults import ARRIVALS, DAMAGES
from failure_lab.interruption import FAIL_MODES, FAIL_POINTS
from failure_lab.paths import DEFAULT_ARTIFACTS_DIR
from failure_lab.runner import run_experiment
from failure_lab.scenarios import SCENARIOS, STRATEGIES

EXIT_OK, EXIT_EXECUTION_FAILED, EXIT_INTEGRITY = 0, 1, 3
SHOWN_DIVERGENCES = 5


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command == "list":
        return _list()
    try:
        if args.command == "evaluate":
            return _report_evaluation(*evaluate(_dataset(args), args.artifacts_dir, args.jobs))
        configs = _configs(args)
        records = [run_experiment(config, args.artifacts_dir) for config in configs]
    except ValueError as error:
        parser.error(str(error))
    return _report_run(records[0], args) if args.command == "run" else _report_compare(records)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="failure-lab",
        description="Run reproducible data pipeline incidents and verify the resulting state.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="list the available scenarios")
    run = commands.add_parser("run", help="run one scenario with one strategy")
    compare = commands.add_parser("compare", help="run one scenario with every relevant strategy")
    evaluate = commands.add_parser("evaluate", help="run every incident with every strategy")
    evaluate.add_argument("--jobs", type=int, default=4, help="experiments at a time (default: 4)")
    for command in (run, compare, evaluate):
        command.add_argument(
            "--source",
            choices=("generated", "fixture"),
            default="generated",
            help="seeded generator, or the hand-written dataset in fixtures/ (default: generated)",
        )
        command.add_argument("--seed", type=int, help="generator seed (default: 42)")
        command.add_argument("--orders", type=int, help="orders to generate (default: 20)")
        command.add_argument("--batches", type=int, help="batches to generate (default: 5)")
        command.add_argument("--artifacts-dir", type=Path, default=DEFAULT_ARTIFACTS_DIR)
    for command in (run, compare):
        command.add_argument("scenario", choices=SCENARIOS)
        command.add_argument(
            "--replay-batch", type=int, help="duplicate-batch only: 1-based batch to replay"
        )
        command.add_argument(
            "--fail-point", choices=FAIL_POINTS, help="partial-write only: where the attempt stops"
        )
        command.add_argument(
            "--fail-delivery", type=int, help="partial-write only: delivery being processed then"
        )
        command.add_argument(
            "--fail-mode",
            choices=FAIL_MODES,
            help="partial-write only: SIGKILL (default) or a Python exception",
        )
        command.add_argument(
            "--damage", choices=DAMAGES, help="partial-delivery only: what goes wrong in transit"
        )
        command.add_argument(
            "--damage-batch", type=int, help="partial-delivery only: 1-based batch to damage"
        )
        command.add_argument(
            "--late-batch", type=int, help="late-events only: 1-based batch that arrives last"
        )
        command.add_argument(
            "--fail-times", type=int, help="partial-write only: attempts in a row that stop there"
        )
        command.add_argument(
            "--missing-batch", type=int, help="missing-delivery only: 1-based batch not delivered"
        )
        command.add_argument(
            "--arrival", choices=ARRIVALS, help="missing-delivery only: when it does arrive"
        )
    run.add_argument("--strategy", choices=STRATEGIES, default="resilient")
    return parser


def _dataset(args: argparse.Namespace) -> dict:
    generator = {
        name: getattr(args, name)
        for name in ("seed", "orders", "batches")
        if getattr(args, name) is not None
    }
    if generator and args.source == "fixture":
        raise ValueError("--seed, --orders and --batches do not apply to --source fixture")
    return {"source": args.source, **generator}


def _configs(args: argparse.Namespace) -> list[ExperimentConfig]:
    dataset = _dataset(args)
    options = {name: getattr(args, name) for name in SCENARIO_OPTIONS}
    compared = SCENARIOS[args.scenario].compared
    strategies = [args.strategy] if args.command == "run" else compared
    return [ExperimentConfig(args.scenario, s, **dataset, **options) for s in strategies]


def _list() -> int:
    for scenario in SCENARIOS.values():
        print(f"{scenario.name:<16} {scenario.incident or '-':<4} {scenario.description}")
    print(f"\nstrategies: {', '.join(STRATEGIES)}")
    return EXIT_OK


def _report_run(record: dict, args: argparse.Namespace) -> int:
    print(f"run          {record['run_id']}")
    print(f"experiment   {record['experiment_id']}")
    print(f"execution    {record['execution_status']} in {record['duration_seconds']}s")
    print(f"integrity    {record['integrity_status']}")
    if record["error"]:
        print(f"error        {record['error']}")
    if record["observed"]:
        print(f"\n{'':<24} {'expected':>10} {'observed':>10}")
        for label, expected, observed in _measures(record):
            print(f"{label:<24} {expected:>10} {observed:>10}")
    _print_timeline(record)
    if record["divergences"]:
        print(f"\n{sum(record['divergence_counts'].values())} divergences")
        for name, count in record["divergence_counts"].items():
            print(f"  {name}: {count}")
        print(f"first {min(SHOWN_DIVERGENCES, len(record['divergences']))}:")
        for d in record["divergences"][:SHOWN_DIVERGENCES]:
            key = ", ".join(map(str, d["key"]))
            print(f"  {d['relation']} [{key}] {d['kind']}")
            print(f"    expected {_rows(d['expected'])}")
            print(f"    observed {_rows(d['observed'])}")
    print(f"\nartifacts    {args.artifacts_dir / 'runs' / record['run_id']}")
    if record["execution_status"] == "failed":
        return EXIT_EXECUTION_FAILED
    return EXIT_OK if record["integrity_status"] == "conformant" else EXIT_INTEGRITY


def _report_compare(records: list[dict]) -> int:
    print(f"scenario: {records[0]['scenario']}\n")
    print(f"{'':<24} {'ground truth':>16}" + "".join(f"{r['strategy']:>16}" for r in records))
    truth = [(label, expected) for label, expected, _ in _measures(records[0], observed=False)]
    for position, (label, expected) in enumerate(truth):
        cells = [str(_measures(r)[position][2]) if r["observed"] else "-" for r in records]
        print(f"{label:<24} {expected:>16}" + "".join(f"{c:>16}" for c in cells))
    for label, field in (
        ("execution", "execution_status"),
        ("integrity", "integrity_status"),
        ("hypothesis", "expected_integrity_status"),
        ("containment", "containment"),
        ("recovery", "recovery"),
    ):
        print(f"{label:<24} {'':>16}" + "".join(f"{r[field]:>16}" for r in records))
    for record in records:
        _print_timeline(record)
    print()
    for record in records:
        print(f"{record['strategy']:<14} {record['run_id']}")
        if record["error"]:
            print(f"               {record['error']}")
    if any(r["execution_status"] == "failed" for r in records):
        return EXIT_EXECUTION_FAILED
    held = all(r["integrity_status"] == r["expected_integrity_status"] for r in records)
    print(f"\nhypothesis {'held' if held else 'REFUTED'} for this configuration")
    return EXIT_OK if held else EXIT_INTEGRITY


def _report_evaluation(directory: Path, rows: list[dict]) -> int:
    print(as_markdown(rows))
    print(f"saved to {directory}")
    if errors := [row for row in rows if row["error"]]:
        for row in errors:
            print(f"{row['run_id']}: {row['error']}")
        return EXIT_EXECUTION_FAILED
    refuted = [row["run_id"] for row in rows if not row["hypothesis_held"]]
    print(f"{len(rows)} experiments, {len(rows) - len(refuted)} as hypothesised", *refuted)
    return EXIT_INTEGRITY if refuted else EXIT_OK


def _print_timeline(record: dict) -> None:
    """What consumers could see after each attempt. Only interesting if there was more than one."""
    if len(record["observations"]) < 2:
        return
    print(f"\nwhat consumers of {record['strategy']} see:")
    for o in record["observations"]:
        behind = o["deliveries_behind"]
        if not o["consistent"]:
            verdict = "INCONSISTENT"
        elif behind:
            verdict = f"consistent, {behind} behind"
        else:
            verdict = "consistent, current"
        print(
            f"  {o['label']:<24} {verdict:<24}"
            f"{o['events_missing']:>3} events missing, {o['events_not_received']:>3} not received, "
            f"revenue {o['visible']['revenue_cents'] / 100:.2f}"
        )


def _measures(record: dict, observed: bool = True) -> list[tuple[str, str, str]]:
    expected_side = record["expected"]
    observed_side = record["observed"] if observed else expected_side
    rows = [
        (f"{name} rows", str(count), str(observed_side["rows"][name]))
        for name, count in expected_side["rows"].items()
    ]
    revenue = [f"{side['revenue_cents'] / 100:.2f}" for side in (expected_side, observed_side)]
    return [*rows, ("paid revenue", *revenue)]


def _rows(rows: list) -> str:
    return "; ".join("(" + ", ".join(map(str, row)) + ")" for row in rows) or "nothing"


if __name__ == "__main__":
    sys.exit(main())
