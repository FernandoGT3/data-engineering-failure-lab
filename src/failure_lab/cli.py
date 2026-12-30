"""Command line interface.

Exit codes:

0. The state is correct (``run``), or every hypothesis held (``compare``, ``evaluate``).
1. The pipeline failed to execute and, for ``compare`` and ``evaluate``, should not have.
2. Invalid usage.
3. The pipeline executed, but the state is wrong (``run``) or a hypothesis was refuted.
"""

import argparse
import json
import sys
from datetime import timedelta
from importlib import import_module
from pathlib import Path

from failure_lab import publication
from failure_lab.conflicts import describe_conflicts
from failure_lab.demo import build_demo
from failure_lab.evaluation import as_markdown, evaluate
from failure_lab.expectations import FIRST_DAY, state_of
from failure_lab.experiment import SCENARIO_OPTIONS, ExperimentConfig
from failure_lab.export_check import find_problems
from failure_lab.faults import ARRIVALS, DAMAGES, DRIFTS
from failure_lab.history import STATUSES, describe, find_run, load_history
from failure_lab.interruption import FAIL_MODES, FAIL_POINTS
from failure_lab.journal import read_journal
from failure_lab.live import move_clock, read_clock
from failure_lab.locking import RunLocked
from failure_lab.paths import DEFAULT_ARTIFACTS_DIR, DEFAULT_REPORTS_DIR
from failure_lab.regression import UPDATE_KEYS
from failure_lab.report import build_report
from failure_lab.retention import prunable, prune
from failure_lab.runner import advance, create_run, run_experiment
from failure_lab.scenarios import SCENARIOS, STRATEGIES
from failure_lab.telemetry import prometheus, trace

EXIT_OK, EXIT_EXECUTION_FAILED, EXIT_INTEGRITY = 0, 1, 3
SHOWN_DIVERGENCES = 5


def main(argv: list[str] | None = None) -> int:
    arguments = sys.argv[1:] if argv is None else argv
    if arguments[:1] in (["streaming"], ["lakehouse"]):
        return _optional(arguments[0], arguments[1:])
    parser = _build_parser()
    args = parser.parse_args(arguments)
    if args.command == "list":
        return _list()
    try:
        if args.command in _HISTORY_COMMANDS:
            return _HISTORY_COMMANDS[args.command](args)
        if args.command == "evaluate":
            return _report_evaluation(*evaluate(_dataset(args), args.artifacts_dir, args.jobs))
        configs = _configs(args)
        if args.command == "start":
            print(create_run(configs[0], args.artifacts_dir, live=True).name)
            return EXIT_OK
        records = [run_experiment(config, args.artifacts_dir) for config in configs]
    except RunLocked as error:
        print(f"refused: {error}", file=sys.stderr)
        return EXIT_EXECUTION_FAILED
    except ValueError as error:
        parser.error(str(error))
    return _report_run(records[0], args) if args.command == "run" else _report_compare(records)


def _optional(lab: str, argv: list[str]) -> int:
    """An optional lab has a command line of its own, and is not imported before it is needed."""
    try:
        commands = import_module(f"failure_lab.{lab}.cli")
    except ModuleNotFoundError as error:
        print(f"{error.name} is not installed. Run: uv sync --extra {lab}", file=sys.stderr)
        return 2
    return commands.main(argv)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="failure-lab",
        description="Run reproducible data pipeline incidents and verify the resulting state.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="list the available scenarios")
    commands.add_parser("streaming", help="the optional streaming and CDC lab, which needs Docker")
    commands.add_parser("lakehouse", help="the optional lab about Apache Iceberg tables")
    run = commands.add_parser("run", help="run one scenario with one strategy")
    compare = commands.add_parser("compare", help="run one scenario with every relevant strategy")
    start = commands.add_parser(
        "start", help="create a run that waits for its clock, for a supervisor such as Dagster"
    )
    evaluate = commands.add_parser("evaluate", help="run every incident with every strategy")
    evaluate.add_argument("--jobs", type=int, default=4, help="experiments at a time (default: 4)")
    for command in (run, compare, evaluate, start):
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
    for command in (run, compare, start):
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
        command.add_argument(
            "--drift", choices=DRIFTS, help="schema-drift only: what the producer changes"
        )
        command.add_argument(
            "--drift-batch", type=int, help="schema-drift only: 1-based batch that changes"
        )
        command.add_argument(
            "--update-key",
            choices=UPDATE_KEYS,
            help="wrong-update-key only: what replaces order_id",
        )
        command.add_argument(
            "--regression-from",
            type=int,
            help="wrong-update-key only: first delivery processed with the wrong key",
        )
    for command in (run, start):
        command.add_argument("--strategy", choices=STRATEGIES, default="resilient")
    _add_history_commands(commands)
    return parser


def _add_history_commands(commands) -> None:
    resume = commands.add_parser("resume", help="continue a run that was interrupted or waits")
    clock = commands.add_parser("clock", help="move the simulated clock of a run made by start")
    clock.add_argument("--hours", type=float, required=True, help="how far to move it")
    history = commands.add_parser("history", help="list past runs of the batch lab")
    history.add_argument("--incident", help="for example F03")
    history.add_argument("--scenario", choices=SCENARIOS)
    history.add_argument("--strategy", choices=STRATEGIES)
    history.add_argument("--status", choices=STATUSES)
    history.add_argument("--limit", type=int, default=20, help="newest runs shown (default: 20)")
    inspect = commands.add_parser("inspect", help="explain one run: attempts, publications, gaps")
    inspect.add_argument("--batch", help="only the state of this batch, by its id")
    for command in (history, inspect):
        command.add_argument("--json", action="store_true", help="print it as JSON")
    metrics = commands.add_parser("metrics", help="print the history as Prometheus text")
    trace_ = commands.add_parser("trace", help="print one run as an OpenTelemetry trace (OTLP)")
    prune_ = commands.add_parser("prune", help="free disk space used by old successful runs")
    prune_.add_argument("--keep", type=int, default=20, help="newest runs to leave alone")
    prune_.add_argument("--apply", action="store_true", help="remove; otherwise only list")
    report = commands.add_parser("report", help="build the Failure Lab Explorer from past runs")
    report.add_argument(
        "--run-id", action="append", help="only this run, by a unique part of its id; repeatable"
    )
    report.add_argument("--output", type=Path, default=DEFAULT_REPORTS_DIR / "explorer")
    report.add_argument(
        "--streaming-dir",
        type=Path,
        default=DEFAULT_ARTIFACTS_DIR / "streaming",
        help="evidence of the streaming lab; what is not there is not shown",
    )
    report.add_argument(
        "--lakehouse-dir",
        type=Path,
        default=DEFAULT_ARTIFACTS_DIR / "lakehouse",
        help="evidence of the lakehouse lab; what is not there is not shown",
    )
    demo = commands.add_parser("demo", help="run every incident and build the Explorer from it")
    demo.add_argument("--output", type=Path, default=DEFAULT_REPORTS_DIR / "demo")
    demo.add_argument("--jobs", type=int, default=4, help="experiments at a time (default: 4)")
    demo.add_argument(
        "--streaming-dir", type=Path, help="also show the streaming matrix, from its evidence"
    )
    demo.add_argument(
        "--lakehouse-dir", type=Path, help="also show the lakehouse lab, from its evidence"
    )
    demo.add_argument("--artifacts-dir", type=Path, default=DEFAULT_ARTIFACTS_DIR / "demo")
    check = commands.add_parser(
        "check-export", help="look for private data in a generated site before publishing it"
    )
    check.add_argument("directory", type=Path)
    whole = commands.add_parser(
        "check-demo", help="check that a generated site is the whole public demo"
    )
    whole.add_argument("directory", type=Path)
    whole.add_argument("--commit", help="the only code that may have made it")
    fetch_ = commands.add_parser("fetch-demo", help="copy a published site, and check every file")
    fetch_.add_argument("address")
    fetch_.add_argument("directory", type=Path, help="a directory that does not exist yet")
    for command in (resume, clock, inspect, trace_):
        command.add_argument("run_id", help="a run id, or any part of it that is unique")
    for command in (resume, clock, history, inspect, metrics, trace_, prune_, report):
        command.add_argument("--artifacts-dir", type=Path, default=DEFAULT_ARTIFACTS_DIR)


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
    strategies = compared if args.command == "compare" else [args.strategy]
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
        # Next to the integrity, because this is what it was predicted to be, wrong or right.
        ("predicted integrity", "expected_integrity_status"),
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
            print(f"               {record['error'].splitlines()[0]}")
    if any(r["execution_status"] != r["expected_execution_status"] for r in records):
        return EXIT_EXECUTION_FAILED
    held = all(r["integrity_status"] == r["expected_integrity_status"] for r in records)
    print(f"\nhypothesis {'held' if held else 'REFUTED'} for this configuration")
    return EXIT_OK if held else EXIT_INTEGRITY


def _report_evaluation(directory: Path, rows: list[dict]) -> int:
    print(as_markdown(rows))
    print(f"saved to {directory}")
    if errors := [row for row in rows if row["unexpected_failure"]]:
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


def _resume(args: argparse.Namespace) -> int:
    return _report_run(advance(find_run(args.artifacts_dir, args.run_id)), args)


def _clock(args: argparse.Namespace) -> int:
    run_dir = find_run(args.artifacts_dir, args.run_id)
    now = read_clock(run_dir)
    move_clock(run_dir, (now or FIRST_DAY) + timedelta(hours=args.hours))
    print(f"{run_dir.name} is now at {read_clock(run_dir)}")
    return EXIT_OK


def _history(args: argparse.Namespace) -> int:
    filters = ("incident", "scenario", "strategy", "status")
    wanted = {f: getattr(args, f) for f in filters if getattr(args, f) is not None}
    runs = [
        r for r in load_history(args.artifacts_dir) if all(r[f] == v for f, v in wanted.items())
    ]
    shown = runs[-args.limit :] if args.limit > 0 else []
    if args.json:
        print(json.dumps(shown, indent=2))
        return EXIT_OK
    row = "{:<52} {:<4} {:<11} {:<13} {:<8} {:>5} {:>9}  {}"
    header = ("run", "", "status", "final state", "exposed", "tries", "recovery", "notes")
    print(row.format(*header))
    for r in shown:
        exposed = {True: "yes", False: "no", None: "-"}[r["consumers_exposed"]]
        recovery = f"{r['recovery_seconds']:.1f}s" if r["recovery_seconds"] is not None else "-"
        integrity = r["integrity"] if r["integrity"] != "not_evaluated" else "-"
        print(
            row.format(
                r["run_id"],
                r["incident"] or "-",
                r["status"],
                integrity,
                exposed,
                r["attempts"] or "-",
                recovery,
                _notes(r),
            ).rstrip()
        )
    print(f"\n{len(shown)} of {len(runs)} batch runs")
    return EXIT_OK


def _notes(run: dict) -> str:
    notes = [f"{batch} {state}" for batch, state in run["absent_batches"].items()]
    notes += [f"delivery {d['delivery_seq']} {d['verdict']}" for d in run["deliveries_refused"]]
    if run["conflicts"] and run["conflicts"]["events"]:
        notes.append(describe_conflicts(run["conflicts"]))
    if run["hypothesis_held"] is False:
        notes.append("HYPOTHESIS REFUTED")
    if run["error"]:
        notes.append(run["error"].splitlines()[0][:80])
    return ", ".join(notes)


def _inspect(args: argparse.Namespace) -> int:
    run_dir = find_run(args.artifacts_dir, args.run_id)
    summary = describe(run_dir)
    result_file = run_dir / "result.json"
    record = json.loads(result_file.read_text()) if result_file.exists() else {}
    batches = (record.get("expectations") or {}).get("batches", {})
    if args.batch:
        print(f"{args.batch}: {state_of(batches, args.batch)}")
        return EXIT_OK
    if args.json:
        print(json.dumps(summary | {"expectations": record.get("expectations")}, indent=2))
        return EXIT_OK
    for name in ("run_id", "experiment_id", "status", "integrity", "hypothesis_held", "error"):
        if summary[name] is not None:
            print(f"{name.replace('_', ' '):<18} {summary[name]}")
    published = summary["last_publication"]
    print(f"{'last publication':<18} {_publication(published)}")
    if record.get("attempts"):
        print("\nattempts:")
    for a in record.get("attempts", []):
        context = a.get("context") or {}
        by = "the lab"
        if context:
            by = f"Dagster run {context['dagster_run_id'][:8]}, retry {context['dagster_retry']}"
        seconds = a.get("duration_seconds")
        print(
            f"  {a['attempt']}  {a.get('label') or '-':<28} {a.get('outcome') or 'unfinished':<10}"
            f" {'-' if seconds is None else f'{seconds:.1f}s':>7}  by {by}"
        )
    _print_timeline(record | {"observations": record.get("observations", [])})
    for title, step in (("published", "published"), ("withheld", "withheld")):
        entries = [e for e in read_journal(run_dir / "journal.jsonl") if e["step"] == step]
        if entries:
            print(f"\n{title}:")
        for e in entries:
            why = f"generation {e['generation']}" if step == "published" else _blockers(e)
            print(f"  {e['at'][:19]}  attempt {e['attempt']}, delivery {e['delivery_seq']}: {why}")
    for refused in summary["deliveries_refused"]:
        reasons = "; ".join(refused["reasons"] or [])
        print(f"\ndelivery {refused['delivery_seq']} {refused['verdict']}: {reasons}")
    if summary["conflicts"] and summary["conflicts"]["events"]:
        print(f"\n{describe_conflicts(summary['conflicts'])}")
        for c in (record.get("conflicts") or {}).get("listed", []):
            orders, deliveries = ", ".join(c["orders"]), ", ".join(map(str, c["deliveries"]))
            print(
                f"  {c['event_id']}  {c['kind']:<8}  {c['versions']} versions, "
                f"orders {orders}, deliveries {deliveries}"
            )
        print(
            "  the pipeline does not choose between them; the full rows are in quarantined_events"
        )
    if batches:
        print(f"\nannounced batches, as of {record['expectations']['as_of']}:")
    for batch, s in batches.items():
        print(f"  {batch}  {s['state']:<12} received {s['received_at'] or 'never'}")
    print(f"\nevidence           {run_dir}")
    return EXIT_OK


def _publication(published: dict | None) -> str:
    if published is None:
        return "none"
    return f"generation {published['generation']}, delivery {published['through_delivery_seq']}"


def _blockers(entry: dict) -> str:
    return "because of " + ", ".join(f"{b['batch_id']} ({b['status']})" for b in entry["blockers"])


def _metrics(args: argparse.Namespace) -> int:
    print(prometheus(load_history(args.artifacts_dir), args.artifacts_dir / "runs"), end="")
    return EXIT_OK


def _trace(args: argparse.Namespace) -> int:
    run_dir = find_run(args.artifacts_dir, args.run_id)
    if not (run_dir / "progress.json").exists() or not (run_dir / "result.json").exists():
        raise ValueError(f"{run_dir.name} has no recorded attempts to trace")
    print(json.dumps(trace(run_dir)))
    return EXIT_OK


def _prune(args: argparse.Namespace) -> int:
    candidates = prunable(args.artifacts_dir, args.keep)
    for run_dir, size in candidates:
        if args.apply:
            prune(run_dir)
        print(f"{run_dir.name:<56} {size / 1e6:>8.1f} MB")
    total = sum(size for _, size in candidates) / 1e6
    done = "freed" if args.apply else "would be freed; nothing was removed, use --apply to do it"
    print(f"{len(candidates)} batch runs, {total:.1f} MB {done}")
    return EXIT_OK


def _report(args: argparse.Namespace) -> int:
    _announce(
        *build_report(
            args.artifacts_dir,
            args.output,
            args.run_id,
            streaming_dir=args.streaming_dir,
            lakehouse_dir=args.lakehouse_dir,
        )
    )
    return EXIT_OK


def _demo(args: argparse.Namespace) -> int:
    page, laboratories, unexpected = build_demo(
        args.artifacts_dir, args.output, args.jobs, args.streaming_dir, args.lakehouse_dir
    )
    _announce(page, laboratories)
    for run_id in unexpected:
        print(f"{run_id} did not behave as documented", file=sys.stderr)
    return EXIT_INTEGRITY if unexpected else EXIT_OK


def _check_export(args: argparse.Namespace) -> int:
    return _say(args.directory, find_problems(args.directory), "nothing private found")


def _check_demo(args: argparse.Namespace) -> int:
    runs = " + ".join(f"{number} {name}" for name, number in publication.RUNS.items())
    return _say(
        args.directory, publication.incomplete(args.directory, args.commit), f"whole: {runs}"
    )


def _fetch_demo(args: argparse.Namespace) -> int:
    return _say(
        args.directory, publication.fetch(args.address, args.directory), "every file is as listed"
    )


def _say(directory: Path, problems: list[str], fine: str) -> int:
    for problem in problems:
        print(problem, file=sys.stderr)
    print(f"{directory}: {f'{len(problems)} problems' if problems else fine}")
    return EXIT_EXECUTION_FAILED if problems else EXIT_OK


def _announce(page: Path, laboratories: dict[str, dict]) -> None:
    for name, lab in laboratories.items():
        print(f"{name:<10} {_counted(lab)}")
    print(f"open {page.resolve().as_uri()}")


def _counted(lab: dict) -> str:
    """What a report has of one laboratory. Nothing is added up over the laboratories."""
    if not lab["included"]:
        return "not part of this report"
    done, open_, unreadable = lab["with_result"], lab["without_result"], lab["unreadable"]
    parts = []
    if done or open_ or unreadable:
        parts.append(f"{done} run{'' if done == 1 else 's'} with a result")
    if open_:
        parts.append(f"{open_} without one")
    if unreadable:
        parts.append(f"{unreadable} that cannot be read")
    if races := lab.get("races"):
        parts.append(f"{races} race{'' if races == 1 else 's'}")
    return ", ".join(parts) or "no runs"


_HISTORY_COMMANDS = {
    "resume": _resume,
    "clock": _clock,
    "history": _history,
    "inspect": _inspect,
    "metrics": _metrics,
    "trace": _trace,
    "prune": _prune,
    "report": _report,
    "demo": _demo,
    "check-export": _check_export,
    "check-demo": _check_demo,
    "fetch-demo": _fetch_demo,
}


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
