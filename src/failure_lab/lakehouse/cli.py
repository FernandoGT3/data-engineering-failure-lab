"""``failure-lab lakehouse ...``. Exit codes are those of the other commands."""

import argparse
import json
import sys
from pathlib import Path

from failure_lab.lakehouse import catalogs
from failure_lab.lakehouse.experiment import ExperimentError, run_cells
from failure_lab.lakehouse.inspection import Inspection
from failure_lab.lakehouse.scenarios import CASES, CELLS, SCENARIOS, Options
from failure_lab.lakehouse.storm import STORM_STRATEGIES, storm
from failure_lab.paths import DEFAULT_REPORTS_DIR

EXIT_OK, EXIT_FAILED, EXIT_REFUTED = 0, 1, 3


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="failure-lab lakehouse",
        description="Apache Iceberg tables, with writers that really fail and really meet.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("up", help="start PostgreSQL as the catalog, and wait until it is healthy")
    commands.add_parser("status", help="show it")
    commands.add_parser("down", help="remove it and its data, but no table and no evidence")
    compare = commands.add_parser("compare", help="run one scenario with every strategy")
    compare.add_argument("scenario", choices=SCENARIOS)
    compare.add_argument("--case", choices=list(CASES))
    evaluate = commands.add_parser("evaluate", help="run every scenario with every strategy")
    evaluate.add_argument("--reports-dir", type=Path, default=DEFAULT_REPORTS_DIR)
    for command in (compare, evaluate):
        command.add_argument("--catalog", choices=catalogs.KINDS, default="postgres")
        command.add_argument("--seed", type=int, default=Options.seed)
        command.add_argument("--orders", type=int, default=Options.orders)
        command.add_argument("--jobs", type=int, default=4, help="experiments at the same time")
    storm_ = commands.add_parser("storm", help="let many writers race, without any order")
    storm_.add_argument("--catalog", choices=catalogs.KINDS, default="postgres")
    storm_.add_argument("--writers", type=int, default=6)
    storm_.add_argument("--operations", type=int, default=10, help="of each writer")
    snapshots = commands.add_parser("snapshots", help="show the history of a table of a run")
    snapshots.add_argument("run", type=Path, help="the directory of the run")
    snapshots.add_argument("--at", metavar="SNAPSHOT", help="read the table as of this snapshot")
    args = parser.parse_args(argv)
    try:
        if args.command == "up":
            catalogs.up()
        elif args.command == "down":
            catalogs.down()
        elif args.command == "status":
            for service in catalogs.status():
                print(f"{service['Service']:<10} {service['State']:<10} {service['Health'] or '-'}")
        elif args.command == "snapshots":
            _snapshots(parser, args)
        elif args.command == "storm":
            return _storm(args)
        else:
            return _experiments(parser, args)
    except (catalogs.CatalogError, ExperimentError) as error:
        print(f"error: {error}", file=sys.stderr)
        return EXIT_FAILED
    return EXIT_OK


def _storm(args: argparse.Namespace) -> int:
    results = [
        storm(strategy, args.catalog, args.writers, args.operations, catalogs.STATE_DIR)
        for strategy in STORM_STRATEGIES
    ]
    header = (
        *("Strategy", "Done", "Rejected", "Failed writers", "Lost", "Twice"),
        *("Refused by the catalog", "By the library", "Seconds", "Unreferenced data files"),
    )
    rows = [
        (
            r["strategy"],
            f"{r['done']} of {r['operations']}",
            *(r["rejected"], r["failed"], len(r["lost"]), len(r["twice"])),
            *(r["conflicts"]["refused_by_catalog"], r["conflicts"]["refused_by_library"]),
            *(r["seconds"], r["unreferenced"]["data"]),
        )
        for r in results
    ]
    print(_table([header, *rows]))
    broken = any(r["lost"] or r["twice"] or r["there_but_rejected"] for r in results)
    return EXIT_REFUTED if broken else EXIT_OK


def _snapshots(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    """Needs no catalog. The file that it pointed to at the end says everything."""
    result = args.run / "result.json"
    if not result.exists():
        parser.error(f"{args.run} is not the directory of a run")
    found = Inspection(str((args.run / json.loads(result.read_text())["metadata"]).absolute()))
    snapshots = {snapshot["id"]: snapshot for snapshot in found.snapshots()}
    if args.at:
        if args.at not in snapshots:
            parser.error(f"the table has no snapshot {args.at}")
        for row in found.state(args.at)["orders"]:
            print(*row, sep=" | ")
        return
    header = ("Snapshot", "Parent", "Operation", "By", "Files", "Rows", "Revenue", "Readers saw it")
    rows = [
        (
            s["id"],
            s["parent"] or "-",
            s["operation"],
            s["operation_id"] or "-",
            f"+{len(s['files_added'])} -{len(s['files_no_longer_referred_to'])}",
            s["rows"],
            f"{s['revenue_cents'] / 100:,.2f}",
            "yes" if s["was_current"] else "never",
        )
        for s in snapshots.values()
    ]
    print(_table([header, *rows]))


def _experiments(parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    cases = tuple(CASES) if args.command == "evaluate" else SCENARIOS[args.scenario]
    if args.command == "compare" and args.case:
        if args.case not in cases:
            parser.error(f"{args.case} is not a case of {args.scenario}")
        cases = (args.case,)
    if args.catalog == "sqlite" and all(CASES[case].reply_lost for case in cases):
        parser.error("SQLite has no connection that could break. Use --catalog postgres")
    if args.orders < 8:
        parser.error("--orders must be at least 8, or operations would have nothing to change")
    cells = [cell for cell in CELLS if cell[0] in cases]
    options = Options(args.seed, args.orders)
    results = run_cells(cells, options, args.catalog, catalogs.STATE_DIR, args.jobs)
    text = as_markdown(results)
    print(text)
    for result in results:
        for problem in result["problems"]:
            print(f"{result['case']} with {result['strategy']}: {problem}", file=sys.stderr)
    if args.command == "evaluate":
        directory = args.reports_dir / "lakehouse"
        directory.mkdir(parents=True, exist_ok=True)
        (directory / f"results-{args.catalog}.md").write_text(text)
        (directory / f"results-{args.catalog}.json").write_text(
            json.dumps(results, indent=2, default=str) + "\n"
        )
    return EXIT_OK if all(r["hypothesis"]["as_documented"] for r in results) else EXIT_REFUTED


def as_markdown(results: list[dict]) -> str:
    header = (
        *("Case", "Strategy", "Reported", "Result", "Rows", "Revenue", "Conflicts refused by"),
        *("Told to the writer", "Never meant", "Unreferenced data files", "Hypothesis"),
    )
    rows = []
    for r in results:
        revenue = (r["revenue_cents"]["observed"] - r["revenue_cents"]["expected"]) / 100
        rows_off = r["rows"]["observed"] - r["rows"]["expected"]
        refused = [
            f"{who} {n}"
            for who in ("catalog", "library")
            if (n := r["conflicts"][f"refused_by_{who}"])
        ]
        rows.append(
            (
                r["case"],
                r["strategy"],
                "rejected" if r["reported"]["rejected"] else "success",
                r["outcome"],
                f"{rows_off:+}" if rows_off else "right",
                f"{revenue:+,.2f}" if revenue else "right",
                ", ".join(refused) or "-",
                len(r["conflicts"]["told_to_writer"]) or "-",
                f"{r['views']['never_meant']} of {r['views']['observed']}",
                len(r["storage"]["data"]["unreferenced"]) or "-",
                _verdict(r["hypothesis"]),
            )
        )
    held = sum(r["hypothesis"]["held"] for r in results)
    known = sum(r["hypothesis"]["as_documented"] for r in results)
    return (
        f"{_table([header, *rows])}\n\n{held} of {len(results)} hypotheses held. "
        f"{known} of {len(results)} results are the documented ones.\n"
    )


def _table(rows: list[tuple]) -> str:
    lines = [rows[0], ["---"] * len(rows[0]), *rows[1:]]
    return "\n".join(f"| {' | '.join(map(str, row))} |" for row in lines)


def _verdict(hypothesis: dict) -> str:
    if hypothesis["held"]:
        return "held"
    return "refuted, as documented" if hypothesis["as_documented"] else "REFUTED"
