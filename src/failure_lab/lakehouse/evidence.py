"""Turns the evidence of the lakehouse lab into what the Explorer shows. It judges nothing again.

It reads files only, and needs neither PyIceberg nor a catalog. What an experiment did not record is
passed on as not recorded.
"""

import hashlib
import json
from collections import Counter, defaultdict
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path

from failure_lab.journal import read_journal
from failure_lab.lakehouse.contention import GUESSES
from failure_lab.lakehouse.explained import FAMILIES, GROUPS, GUIDE, INCIDENTS, SAME_AS, TRIALS, who
from failure_lab.lakehouse.scenarios import BOUNDED, CASES, CELLS, Options

DIVERGENCES_SHOWN = 20
CATALOGS = ("postgres", "sqlite")  # the first one that has a cell is the one that is shown
DEFAULT = asdict(Options())
_GROUP_OF = {family: group for group, families in GROUPS.items() for family in families}
# What a journal says about a step, apart from when and by whom. Files are only counted.
_DETAILS = ("point", "how", "by", "kind", "reason", "state", "snapshot", "deleted", "pause")
_QUIET = {"creates", "reached", "begins", "commit", "deleted"}


def _documented() -> dict[tuple[str, str, str], object]:
    """Every cell that there should be, in the order of the documentation, and its hypothesis."""
    cells = {("matrix", case, strategy): None for case, strategy in CELLS}
    cells |= {("bounded", case, BOUNDED): None for case in CASES}
    for family, trials in TRIALS.items():
        for case, trial in trials.items():
            cells |= {(family, case, strategy): trial for strategy in trial.expected}
    return cells


CELLS_OF_ALL = _documented()
_ORDER = {cell: n for n, cell in enumerate(CELLS_OF_ALL)}


def collect(root: Path, matrix_only: bool = False) -> tuple[dict, dict[str, dict]]:
    """An overview, and the details of each run by its id. Of repeated runs, the last counts.

    ``matrix_only`` leaves out what somebody ran with other data.
    """
    latest: dict[tuple, dict] = {}
    left_out = Counter()
    for about in sorted(root.glob("*/experiment.json")) if root.is_dir() else []:
        for found in _results(about, left_out):
            if not matrix_only or found["options"] == DEFAULT:
                options = json.dumps(found["options"], sort_keys=True)
                latest[(options, *found["cell"], found["catalog"])] = found
    chosen, others = _by_catalog(latest)
    rows, details = [], {}
    for found in sorted(chosen, key=lambda f: (f["options"] != DEFAULT, _ORDER[f["cell"]])):
        row = _row(found, others.get(_key(found)))
        rows.append(row)
        details[row["id"]] = _detail(found)
    return {
        "guide": GUIDE,
        "incidents": [
            {"id": i, **about, "command": f"uv run --extra lakehouse failure-lab lakehouse {c}"}
            for i, about in INCIDENTS.items()
            if (c := about["command"])
        ],
        "families": [
            {
                "id": family,
                **FAMILIES[family],
                "group": _GROUP_OF.get(family),
                "strategies": {s: who(family, s) for f, _, s in CELLS_OF_ALL if f == family},
                "cases": _cases(family),
            }
            for family in FAMILIES
        ],
        "populations": _populations(rows),
        "origin": _origin(chosen),
        "races": _races(root),
        # Nothing of these is shown, so at least it has to be said that they exist.
        "left_out": {} if matrix_only else dict(left_out),
        "runs": rows,
    }, details


def undocumented(overview: dict) -> list[str]:
    """What keeps these results from being published: missing ones, and those that are not as

    documented. SQLite cannot run some of them, so it takes PostgreSQL to have them all.
    """
    runs = {
        (r["family"], r["case"], r["strategy"]): r
        for r in overview["runs"]
        if r["options"] == DEFAULT
    }
    return [
        f"{' '.join(cell)}: {'not run' if cell not in runs else 'not as documented'}"
        for cell in CELLS_OF_ALL
        if cell not in runs or not runs[cell]["hypothesis"]["as_documented"]
    ]


# --- finding --------------------------------------------------------------------------------------


def _results(about: Path, left_out: Counter) -> list[dict]:
    """The results of one evaluation. What cannot be shown is counted in ``left_out``."""
    found = []
    try:
        experiment = json.loads(about.read_text())
    except ValueError:
        experiment = None
    for directory in sorted(about.parent.glob("*/")):
        path = directory / "result.json"
        if experiment is None or not path.exists():
            # Earlier versions had one directory more, for the family.
            others = [path] if path.exists() else list(directory.glob("*/result.json"))
            left_out["unreadable" if others else "without_result"] += len(others) or 1
            continue
        try:
            kept = json.loads(path.read_text())
            results = kept.get("results") or [kept]
            for result in results:
                family = result.get("family", "").lower() or (
                    "bounded" if result["strategy"] == BOUNDED else "matrix"
                )
                cell = (family, result["case"], result["strategy"])
                if cell not in CELLS_OF_ALL:
                    left_out["unreadable"] += 1
                    continue
                found.append(
                    {
                        "cell": cell,
                        "catalog": result["catalog"],
                        "options": experiment["options"],
                        "experiment": experiment,
                        "directory": directory,
                        "result": result,
                        "table": kept.get("table"),
                    }
                )
        except (ValueError, KeyError, TypeError, AttributeError):
            left_out["unreadable"] += 1  # damaged, or from another version of the lab
    return found


def _key(found: dict) -> tuple:
    return (json.dumps(found["options"], sort_keys=True), *found["cell"])


def _by_catalog(latest: dict[tuple, dict]) -> tuple[list[dict], dict[tuple, dict]]:
    """One result for each cell, and the same one with the other catalog, if there is one."""
    by_cell: dict[tuple, dict[str, dict]] = defaultdict(dict)
    for (*cell, catalog), found in latest.items():
        by_cell[tuple(cell)][catalog] = found
    chosen, others = [], {}
    for cell, found in by_cell.items():
        first, *rest = (found[name] for name in CATALOGS if name in found)
        chosen.append(first)
        if rest:
            others[cell] = rest[0]
    return chosen, others


# --- one run --------------------------------------------------------------------------------------


def _id(found: dict) -> str:
    family, case, strategy = found["cell"]
    stamp = found["directory"].parent.name
    return f"{stamp}-{family}-{case}--{strategy}"


def _row(found: dict, other: dict | None) -> dict:
    family, case, strategy = found["cell"]
    result, trial = found["result"], CELLS_OF_ALL[found["cell"]]
    predicted = getattr(trial, "predicted", True)
    second = result.get("second_reading")
    return {
        "id": _id(found),
        "family": family,
        "case": case,
        "strategy": strategy,
        "catalog": found["catalog"],
        "options": found["options"],
        "outcome": result["outcome"],
        "hypothesis": result["hypothesis"] | {"predicted": predicted},
        "problems": len(result["problems"]),
        # None: not compared, which is not the same as no difference.
        "second_reading": None if second is None else second["agree"],
        "other_catalog": other
        and {"name": other["catalog"], "outcome": other["result"]["outcome"]},
    }


def _detail(found: dict) -> dict:
    result, directory = found["result"], found["directory"]
    table = found["table"] or result.get("table")
    entries = read_journal(directory / "journal.jsonl") if _has_journal(directory) else []
    divergences = result.get("divergences")
    return {
        "attempts": result["attempts"],
        "steps": _steps(entries),
        "files_created": _files_created(entries),
        "table": table
        or {"state": "not recorded", "reason": "this run is from an earlier version"},
        "looks": [_look(look) for look in result.get("looks", [])],
        "rows": _plain(result.get("rows")),
        "revenue_cents": _plain(result.get("revenue_cents")),
        # None: there was nothing to compare, for example because nobody can open the table.
        "divergences": None if divergences is None else divergences[:DIVERGENCES_SHOWN],
        "divergence_count": None if divergences is None else len(divergences),
        "reasons": result.get("reasons") or result.get("deferred_because") or [],
        "problems": result["problems"],
        "second_reading": _second(result.get("second_reading")),
        "facts": {name: result[name] for name in _FACTS if result.get(name) not in (None, [], {})},
        "seconds": result.get("seconds"),
        "code": found["experiment"]["code"],
        "packages": found["experiment"]["packages"],
        "evidence": [
            {
                "path": path.relative_to(directory.parent.parent).as_posix(),
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
            for path in (directory / "result.json", directory / "journal.jsonl")
            if path.exists()
        ],
    }


# Recorded by some families only, and shown as they are.
_FACTS = ("said", "deleted", "damage", "exit_codes", "steps", "questions", "untrue", "facts", "ids")


def _has_journal(directory: Path) -> bool:
    return (directory / "journal.jsonl").exists()


def _plain(value):
    return value if isinstance(value, dict) else None


def _second(reading: dict | None) -> dict:
    if reading is None:
        return {"agree": None, "because": "this run is from before there was a second reader"}
    differences = reading.get("differences", [])
    return {
        "agree": reading["agree"],
        "because": reading.get("because"),
        "compared": reading.get("compared"),
        "differences": [
            {"aspect": d["aspect"], "where": str(d["where"])}
            for d in differences[:DIVERGENCES_SHOWN]
        ],
        "difference_count": len(differences),
    }


def _steps(entries: list[dict]) -> list[dict]:
    """Who did what, in the order of the clock. Without the steps that only an expert looks for."""
    found = []
    for entry in entries:
        if entry["step"] in _QUIET:
            continue
        details = {name: _text(entry[name]) for name in _DETAILS if entry.get(name) is not None}
        found.append(
            {
                "at": entry["at"],
                "writer": entry["writer"],
                "attempt": entry["attempt"],
                "step": entry["step"],
                "operation": entry.get("operation"),
                **details,
            }
        )
    return sorted(found, key=lambda step: step["at"])


def _text(value):
    return value if isinstance(value, (int, float)) else str(value)[:300]


def _files_created(entries: list[dict]) -> dict[str, int]:
    return dict(Counter(e["kind"] for e in entries if e["step"] == "creates"))


def _look(look: dict) -> dict:
    """What an observer saw at a moment: readers, and the storage."""
    storage = {
        kind: {
            "current": found["current"],
            "history": found["history"],
            "unreferenced": len(found["unreferenced"]),
            "missing": len(found["missing"]),
        }
        for kind, found in look.get("storage", {}).items()
        if isinstance(found, dict)
    }
    kept = ("at", "snapshot", "state", "rows", "revenue_cents", "rows_in_all_files")
    return {name: look.get(name) for name in kept} | {"storage": storage}


# --- all of them ----------------------------------------------------------------------------------


def _cases(family: str) -> dict[str, dict]:
    if family in TRIALS:
        return {
            name: {
                "description": trial.description,
                "same_as": SAME_AS.get((family, name)),
                "strategies": list(trial.expected),
            }
            for name, trial in TRIALS[family].items()
        }
    strategies = {
        name: [s for f, c, s in CELLS_OF_ALL if (f, c) == (family, name)] for name in CASES
    }
    return {
        name: {
            "description": case.description,
            "same_as": SAME_AS.get((family, name)),
            "incident": case.incident,
            "strategies": strategies[name],
        }
        for name, case in CASES.items()
    }


POPULATIONS = (
    # id, what it is, name, families
    ("matrix", "main matrix", "Interrupted and concurrent commits (F15, F16)", ("matrix",)),
    ("F17", "trials", "Rollback and time travel (F17)", GROUPS["F17"]),
    ("F18", "trials", "Schema and partition evolution (F18)", GROUPS["F18"]),
    ("F19", "trials", "Orphan files and expiration (F19)", GROUPS["F19"]),
    ("contention", "trials", "A catalog in trouble", GROUPS["contention"]),
    ("bounded", "repeated", "The main matrix once more, with a writer that gives up", ("bounded",)),
    ("maintenance", "trials", "What the maintenance says about itself", GROUPS["maintenance"]),
    ("memory", "trials", "The continuity of memory", GROUPS["memory"]),
)


def _populations(rows: list[dict]) -> list[dict]:
    """Counted apart. They ask different questions, so there is no rate over all of them."""
    found = []
    for name, kind, title, families in POPULATIONS:
        cells = [cell for cell in CELLS_OF_ALL if cell[0] in families]
        mine = [r for r in rows if r["family"] in families and r["options"] == DEFAULT]
        held = [r["hypothesis"]["held"] for r in mine if r["hypothesis"]["predicted"]]
        others = [r["other_catalog"]["outcome"] == r["outcome"] for r in mine if r["other_catalog"]]
        found.append(
            {
                "id": name,
                "kind": kind,
                "name": title,
                "families": families,
                "planned": len(cells),
                "recorded": len(mine),
                "catalogs": dict(Counter(r["catalog"] for r in mine)),
                "outcomes": dict(Counter(r["outcome"] for r in mine).most_common()),
                "held": sum(held),
                "refuted": len(held) - sum(held),
                "observed_only": len(mine) - len(held),
                "undocumented": sum(not r["hypothesis"]["as_documented"] for r in mine),
                "second_reading": {
                    "agree": sum(r["second_reading"] is True for r in mine),
                    "differ": sum(r["second_reading"] is False for r in mine),
                    "not_compared": sum(r["second_reading"] is None for r in mine),
                },
                "other_catalog": {"recorded": len(others), "same": sum(others)},
            }
        )
    return found


def _origin(chosen: list[dict]) -> dict | None:
    """When the results were recorded, and by which code. More than one entry is worth knowing."""
    if not chosen:
        return None
    code = {json.dumps(c, sort_keys=True): c for c in (f["experiment"]["code"] for f in chosen)}
    moments = sorted(f["directory"].parent.name.partition("-")[0] for f in chosen)
    first, last = (
        datetime.strptime(stamp, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC).isoformat()
        for stamp in (moments[0], moments[-1])
    )
    return {
        "first": first,
        "last": last,
        "code": list(code.values()),
        "packages": chosen[-1]["experiment"]["packages"],
    }


def _races(root: Path) -> dict | None:
    """The last ones. They measure one machine, and nothing about them is right or wrong."""
    paths = sorted(root.glob("*/races.json")) if root.is_dir() else []
    if not paths:
        return None
    found = json.loads(paths[-1].read_text())
    names = (
        *("writers", "strategy", "catalog", "planned", "done", "rejected", "not_started"),
        *("commits_tried", "conflicts", "seconds", "data_files_abandoned"),
    )
    broken = ("lost", "twice", "there_but_rejected", "there_but_not_reported", "against_the_clock")
    return {
        "races": [
            {name: race[name] for name in names}
            | {
                "untrue": sum(
                    len(race[b]) if isinstance(race[b], list) else race[b] for b in broken
                )
            }
            for race in found["races"]
        ],
        "guesses": [
            {"text": GUESSES[name], "held": guess["held"], "found": guess["found"]}
            for name, guess in found["guesses"].items()
        ],
        "evidence": {
            "path": paths[-1].relative_to(root).as_posix(),
            "sha256": hashlib.sha256(paths[-1].read_bytes()).hexdigest(),
        },
    }
