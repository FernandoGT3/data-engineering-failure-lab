"""``failure-lab streaming ...``. Exit codes are those of the other commands."""

import argparse
import json
import sys
from pathlib import Path

from failure_lab.paths import DEFAULT_REPORTS_DIR
from failure_lab.streaming import services
from failure_lab.streaming.experiment import GROUP_SIZE, Options, run_cases
from failure_lab.streaming.retention import prunable, prune
from failure_lab.streaming.scenarios import CASES, SCENARIOS, STRATEGIES

EXIT_OK, EXIT_FAILED, EXIT_REFUTED = 0, 1, 3


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="failure-lab streaming",
        description="PostgreSQL, Debezium, Kafka, a consumer and DuckDB, with real failures.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("up", help="start the services, and wait until they are healthy")
    commands.add_parser("status", help="show the services")
    commands.add_parser("down", help="remove the services and their data, but no evidence")
    prune_ = commands.add_parser("prune", help="free the space of old sinks; dry run by default")
    prune_.add_argument("--keep", type=int, default=5, help="newest captures to leave alone")
    prune_.add_argument("--apply", action="store_true", help="really remove them")
    prune_.add_argument("--evidence-dir", type=Path, default=services.STATE_DIR)
    compare = commands.add_parser("compare", help="run one scenario with every strategy")
    compare.add_argument("scenario", choices=SCENARIOS)
    compare.add_argument("--case", choices=list(CASES))
    evaluate = commands.add_parser("evaluate", help="run every scenario with every strategy")
    evaluate.add_argument("--reports-dir", type=Path, default=DEFAULT_REPORTS_DIR)
    for command in (compare, evaluate):
        command.add_argument("--seed", type=int, default=42)
        command.add_argument("--orders", type=int, default=20)
        command.add_argument(
            "--group-size", type=int, default=GROUP_SIZE, help="records per transaction"
        )
        command.add_argument("--kill-group", type=int, help="which group is interrupted")
    args = parser.parse_args(argv)
    try:
        if args.command == "up":
            services.up()
        elif args.command == "down":
            services.down()
        elif args.command == "prune":
            _prune(args)
        elif args.command == "status":
            for service in services.status():
                health = service["Health"] or "-"
                print(f"{service['Service']:<10} {service['State']:<10} {health}")
        else:
            return _experiments(parser, args)
    except services.ServicesError as error:
        print(f"error: {error}", file=sys.stderr)
        return EXIT_FAILED
    return EXIT_OK


def _prune(args: argparse.Namespace) -> None:
    found = prunable(args.evidence_dir, args.keep)
    for run, size in found:
        if args.apply:
            prune(run)
        print(f"{run.parents[1].name}/{run.name:<40} {size / 1e6:>6.1f} MB")
    done = "freed" if args.apply else "would be freed; nothing was removed, use --apply to do it"
    print(f"{len(found)} sinks, {sum(size for _, size in found) / 1e6:.1f} MB {done}")


def _experiments(parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    cases = tuple(CASES) if args.command == "evaluate" else SCENARIOS[args.scenario]
    if args.command == "compare" and args.case:
        if args.case not in cases:
            parser.error(f"{args.case} is not a case of {args.scenario}")
        cases = (args.case,)
    options = Options(args.seed, args.orders, args.group_size, args.kill_group)
    results = run_cases(cases, STRATEGIES, options, services.STATE_DIR)
    text = as_markdown(results)
    print(text)
    if args.command == "evaluate":
        directory = args.reports_dir / "streaming"
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "results.md").write_text(text)
        (directory / "results.json").write_text(json.dumps(results, indent=2, default=str) + "\n")
    if not all(result["reported_success"] for result in results):
        return EXIT_FAILED
    return EXIT_OK if all(r["hypothesis"]["held"] for r in results) else EXIT_REFUTED


def as_markdown(results: list[dict]) -> str:
    header = (
        *("Case", "Strategy", "Reported", "Integrity", "Lost", "Repeated", "Received again"),
        *("Revenue", "Wrong views", "Checks that fail", "Hypothesis"),
    )
    rows = [header, ["---"] * len(header)]
    for r in results:
        revenue = (r["revenue_cents"]["observed"] - r["revenue_cents"]["expected"]) / 100
        rows.append(
            (
                r["case"],
                r["strategy"],
                "success" if r["reported_success"] else "failure",
                r["integrity_status"],
                r["order_changes_lost"],
                r["order_changes_repeated"],
                r["records"]["received_again"],
                f"{revenue:+,.2f}" if revenue else "right",
                f"{r['views']['wrong']} of {r['views']['observed']}",
                len(r["failed_checks"]) or "-",
                "held" if r["hypothesis"]["held"] else "REFUTED",
            )
        )
    held = sum(r["hypothesis"]["held"] for r in results)
    table = "".join(f"| {' | '.join(map(str, row))} |\n" for row in rows)
    return f"{table}\n{held} of {len(results)} hypotheses held.\n"
