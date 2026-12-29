"""``failure-lab streaming ...``. Exit codes are those of the other commands."""

import argparse
import json
import sys
from pathlib import Path

from failure_lab.paths import DEFAULT_REPORTS_DIR
from failure_lab.streaming import detection, services
from failure_lab.streaming.experiment import run_cases
from failure_lab.streaming.retention import prunable, prune
from failure_lab.streaming.scenarios import CASES, CELLS, GROUP_SIZE, SCENARIOS, Options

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
    commands.add_parser(
        "detection", help="simulate every single loss and repetition, and see who notices"
    )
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
        elif args.command == "detection":
            print(detection.as_markdown(detection.study()))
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
    cells = [cell for cell in CELLS if cell[0] in cases]
    results = run_cases(cells, options, services.STATE_DIR)
    text = as_markdown(results)
    print(text)
    if args.command == "evaluate":
        directory = args.reports_dir / "streaming"
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "results.md").write_text(text)
        (directory / "results.json").write_text(json.dumps(results, indent=2, default=str) + "\n")
    return EXIT_OK if all(r["hypothesis"]["as_documented"] for r in results) else EXIT_REFUTED


def as_markdown(results: list[dict]) -> str:
    header = (
        *("Case", "Strategy", "Reported", "Result", "Order changes lost"),
        *("Order changes repeated", "Records received again"),
        *("Revenue", "Wrong views", "Torn", "Never in source", "Checks", "Reconciliation"),
        "Hypothesis",
    )
    rows = [header, ["---"] * len(header)]
    for r in results:
        revenue = (r["revenue_cents"]["observed"] - r["revenue_cents"]["expected"]) / 100
        seen = r["views"]["observed"]
        rows.append(
            (
                r["case"],
                r["strategy"],
                "success" if r["reported_success"] else "unproven" if r["unproven"] else "failure",
                r["outcome"],
                *(_or_dash(r[name]) for name in ("order_changes_lost", "order_changes_repeated")),
                r["records"]["received_again"],
                f"{revenue:+,.2f}" if revenue else "right",
                *(
                    "-" if r["views"][name] is None else f"{r['views'][name]} of {seen}"
                    for name in ("wrong", "torn", "never_in_source")
                ),
                len(r["failed_checks"]) or "-",
                ", ".join(name for name, n in r["reconciliation"]["end"].items() if n) or "-",
                _verdict(r["hypothesis"]),
            )
        )
    held = sum(r["hypothesis"]["held"] for r in results)
    table = "".join(f"| {' | '.join(map(str, row))} |\n" for row in rows)
    known = sum(r["hypothesis"]["as_documented"] for r in results)
    return (
        f"{table}\n{held} of {len(results)} hypotheses held. "
        f"{known} of {len(results)} results are the documented ones.\n"
    )


def _verdict(hypothesis: dict) -> str:
    if hypothesis["held"]:
        return "held"
    return "refuted, as documented" if hypothesis["as_documented"] else "REFUTED"


def _or_dash(value: int | None) -> int | str:
    return "-" if value is None else value
