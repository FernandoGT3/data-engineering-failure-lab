"""``failure-lab lakehouse ...``. Exit codes are those of the other commands."""

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

from failure_lab.lakehouse import catalogs
from failure_lab.lakehouse.campaign import (
    FAMILIES,
    INCIDENTS,
    again_with_bounded,
    families_for,
    run_trials,
)
from failure_lab.lakehouse.contention import GUESSES
from failure_lab.lakehouse.contention_experiment import (
    MUST_BE_EMPTY,
    RACERS,
    check_guesses,
    race,
)
from failure_lab.lakehouse.crosscheck import verify
from failure_lab.lakehouse.experiment import ExperimentError, new_directory, run_cells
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
    trial = commands.add_parser("trial", help="go back, clean up, or lose the catalog (F17, F19)")
    trial.add_argument("what", choices=["all", *INCIDENTS, *FAMILIES])
    trial.add_argument("--case", help="only this case of a family")
    trial.add_argument("--reports-dir", type=Path, default=DEFAULT_REPORTS_DIR)
    for command in (compare, evaluate, trial):
        command.add_argument("--catalog", choices=catalogs.KINDS, default="postgres")
        command.add_argument("--seed", type=int, default=Options.seed)
        command.add_argument("--orders", type=int, default=Options.orders)
        command.add_argument("--jobs", type=int, default=4, help="experiments at the same time")
    storm_ = commands.add_parser("storm", help="let many writers race, without any order")
    storm_.add_argument("--catalog", choices=catalogs.KINDS, default="postgres")
    storm_.add_argument("--writers", type=int, default=6)
    storm_.add_argument("--operations", type=int, default=10, help="of each writer")
    races = commands.add_parser("races", help="compare what giving up costs, with 2 to 8 writers")
    races.add_argument("--catalog", choices=catalogs.KINDS, default="postgres")
    races.add_argument("--writers", type=int, nargs="+", default=[2, 4, 8])
    races.add_argument("--operations", type=int, default=10, help="of each writer")
    races.add_argument("--rounds", type=int, default=3)
    races.add_argument("--reports-dir", type=Path, default=DEFAULT_REPORTS_DIR)
    snapshots = commands.add_parser("snapshots", help="show the history of a table of a run")
    snapshots.add_argument("run", type=Path, help="the directory of the run")
    snapshots.add_argument("--at", metavar="SNAPSHOT", help="read the table as of this snapshot")
    verify_ = commands.add_parser("verify", help="read the tables of experiments a second time")
    verify_.add_argument("directory", type=Path, help="of an evaluation, or of all of them")
    verify_.add_argument("--jobs", type=int, default=4)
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
        elif args.command == "verify":
            return _verify(parser, args)
        elif args.command == "storm":
            return _storm(args)
        elif args.command == "races":
            return _races(args)
        elif args.command == "trial":
            return _trial(parser, args)
        else:
            return _experiments(parser, args)
    except (catalogs.CatalogError, ExperimentError) as error:
        print(f"error: {error}", file=sys.stderr)
        return EXIT_FAILED
    return EXIT_OK


def _verify(parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    """The tables stay as they are. A difference is no error of this command, and still not good."""
    readings = verify(args.directory, args.jobs)
    if not readings:
        parser.error(f"no experiment in {args.directory}")
    words = {True: "agree", False: "DIFFER", None: "not compared"}
    for name, reading in readings.items():
        if reading["agree"] is None:
            print(f"{name}: {reading['because']}")
        for found in reading.get("differences", ()):
            print(f"{name}: {found['aspect']}, {found['where']}")
    counts = Counter(words[reading["agree"]] for reading in readings.values())
    print(", ".join(f"{word}: {counts[word]}" for word in words.values()))
    return EXIT_OK if counts["agree"] == len(readings) else EXIT_REFUTED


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


def _races(args: argparse.Namespace) -> int:
    # One after the other. They measure, and would disturb each other.
    results = [
        race(strategy, args.catalog, writers, args.operations, catalogs.STATE_DIR)
        for _ in range(args.rounds)
        for writers in args.writers
        for strategy in RACERS
    ]
    guesses = check_guesses(results)
    text = races_as_markdown(results, guesses)
    print(text)
    found = {"races": results, "guesses": guesses}
    _save(args.reports_dir, f"races-{args.catalog}", text, found)
    evidence = new_directory(catalogs.STATE_DIR, args.catalog, Options()) / "races.json"
    evidence.write_text(json.dumps(found, indent=2, default=str) + "\n")
    # The guesses are about quantities. They may be wrong, and that is no error.
    return EXIT_REFUTED if any(r[key] for r in results for key in MUST_BE_EMPTY) else EXIT_OK


def races_as_markdown(results: list[dict], guesses: dict[str, dict]) -> str:
    header = (
        *("Writers", "Strategy", "Done", "Rejected", "Not started", "Commits tried", "Refused"),
        *(
            "Seconds",
            "Recovery, median",
            "Longest",
            "Data files abandoned",
            "Written for each kept",
        ),
        "Lost, twice, or misreported",
    )
    rows = [
        (
            r["writers"],
            r["strategy"],
            f"{r['done']} of {r['planned']}",
            *(r["rejected"], r["not_started"], r["commits_tried"], r["conflicts"], r["seconds"]),
            *(r["recovery_seconds"]["median"] or "-", r["recovery_seconds"]["longest"] or "-"),
            *(r["data_files_abandoned"], r["written_for_each_kept"]),
            sum(len(r[key]) if isinstance(r[key], list) else r[key] for key in MUST_BE_EMPTY),
        )
        for r in sorted(results, key=lambda r: (r["writers"], RACERS.index(r["strategy"])))
    ]
    words = {True: "held", False: "refuted", None: "not tried"}
    guessed = [
        (GUESSES[name], ", ".join(map(str, guess["found"])), words[guess["held"]])
        for name, guess in guesses.items()
    ]
    return f"{_table([header, *rows])}\n\n{_table([('Guess', 'Found', 'Result'), *guessed])}\n"


def _trial(parser: argparse.ArgumentParser, args: argparse.Namespace) -> int:
    known = families_for(args.catalog)
    families = known if args.what == "all" else list(INCIDENTS.get(args.what, (args.what,)))
    if not set(families) <= set(known):
        parser.error("SQLite has no connection that could break. Use --catalog postgres")
    if args.case and not any(args.case in FAMILIES[family][0] for family in families):
        parser.error(f"{args.case} is not a case of {args.what}")
    if args.orders < 8:
        parser.error("--orders must be at least 8, or operations would have nothing to change")
    options = Options(args.seed, args.orders)
    results = run_trials(families, options, args.catalog, catalogs.STATE_DIR, args.jobs, args.case)
    text = trials_as_markdown(results)
    if args.what == "contention" or (args.what == "all" and args.catalog == "postgres"):
        more = again_with_bounded(options, args.catalog, catalogs.STATE_DIR, args.jobs)
        text += "\nF15 and F16 once more, with `bounded`:\n\n" + as_markdown(more)
        results += more
    print(text)
    for result in results:
        for problem in result["problems"]:
            print(f"{result['case']} with {result['strategy']}: {problem}", file=sys.stderr)
    if args.what == "all":
        _save(args.reports_dir, f"trials-{args.catalog}", text, results)
    return EXIT_OK if all(r["hypothesis"]["as_documented"] for r in results) else EXIT_REFUTED


def trials_as_markdown(results: list[dict]) -> str:
    parts = []
    for family, (trials, _, _) in FAMILIES.items():
        mine = {(r["case"], r["strategy"]): r for r in results if r["family"].lower() == family}
        if not mine:
            continue
        strategies = [s for s in dict.fromkeys(s for t in trials.values() for s in t.expected)]
        rows = [(f"{family}: what happened", *strategies)]
        for case, trial in trials.items():
            if any((case, s) in mine for s in strategies):
                rows.append((trial.description, *(_cell(mine.get((case, s))) for s in strategies)))
        parts.append(_table(rows))
    held = [r["hypothesis"]["held"] for r in results if r["hypothesis"]["held"] is not None]
    known = sum(r["hypothesis"]["as_documented"] for r in results)
    parts.append(
        f"{sum(held)} of {len(held)} hypotheses held. "
        f"{known} of {len(results)} results are the documented ones."
    )
    return "\n\n".join(parts) + "\n"


def _cell(result: dict | None) -> str:
    if result is None:
        return "-"
    hypothesis = result["hypothesis"]
    if hypothesis["held"]:
        return result["outcome"]
    if hypothesis["held"] is None:
        return f"{result['outcome']} (observed, not predicted)"
    known = "as documented" if hypothesis["as_documented"] else "NOT DOCUMENTED"
    return f"**{result['outcome']}**, not {hypothesis['outcome']} ({known})"


def _save(directory: Path, name: str, text: str, results) -> None:
    directory = directory / "lakehouse"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{name}.md").write_text(text)
    (directory / f"{name}.json").write_text(json.dumps(results, indent=2, default=str) + "\n")


def _snapshots(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    """Needs no catalog. The file that it pointed to at the end says everything."""
    result = args.run / "result.json"
    if not result.exists():
        parser.error(f"{args.run} is not the directory of a run")
    location = args.run / json.loads(result.read_text())["metadata"]
    if not location.exists():
        parser.error("the table cannot be opened: the maintenance has deleted its metadata")
    found = Inspection(str(location.absolute()))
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
        _save(args.reports_dir, f"results-{args.catalog}", text, results)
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
