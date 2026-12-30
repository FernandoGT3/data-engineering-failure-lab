"""Says whether a site is the whole public demo, and whether what is public is the same.

``export_check`` looks for what must not be there. This looks for what has to be. Both read the
finished files, and do not ask the code that made them.
"""

import hashlib
import json
import re
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath

LIST = "SHA256SUMS"
# Written down, and not counted from the scenarios. So an experiment that disappears from the code
# is missed as well. The parts are never added up in the site: they answer different questions.
RUNS = {"batch": 60, "batch with other data": 4, "streaming": 92, "lakehouse": 414}
BESIDES = {"lakehouse with the other catalog, and the same": 371, "races": 27}


def seal(site: Path) -> None:
    """List every file with its hash, in the format of ``sha256sum``."""
    (site / LIST).write_text(
        "".join(f"{_hash(site / name)}  {name}\n" for name in sorted(_names(site)))
    )


def damaged(site: Path) -> list[str]:
    """Files that are missing, changed, or not in the list."""
    try:
        listed = _read(site / LIST)
    except (OSError, ValueError) as error:
        return [f"{LIST}: {error}"]
    there = _names(site)
    changed = {name for name in listed.keys() & there if _hash(site / name) != listed[name]}
    found = [("is missing", listed.keys() - there), ("is not listed", there - listed.keys())]
    found.append(("is not what was listed", changed))
    return [f"{name} {what}" for what, names in found for name in sorted(names)]


def incomplete(site: Path, commit: str | None = None) -> list[str]:
    """What keeps a site from being the public demo, made from ``commit`` and nothing else."""
    if problems := damaged(site):
        return problems
    files = [site / "data" / f"{name}.json" for name in ("report", "streaming", "lakehouse")]
    data = [json.loads(file.read_text()) if file.exists() else None for file in files]
    if None in data:
        return [f"{files[n].name}: nothing of it" for n, lab in enumerate(data) if lab is None]
    report, streaming, lakehouse = data
    matrix = [r["run_id"] for r in report["runs"] if r["evaluation"]]
    other = [r["run_id"] for r in report["runs"] if not r["evaluation"]]
    others = ([r["id"] for r in lab["runs"]] for lab in (streaming, lakehouse))
    runs = dict(zip(RUNS, (matrix, other, *others), strict=True))
    same = sum(p["other_catalog"]["same"] for p in lakehouse["populations"])
    races = len((lakehouse["races"] or {}).get("races", []))
    found = {name: len(ids) for name, ids in runs.items()}
    found |= dict(zip(BESIDES, (same, races), strict=True))
    problems += [
        f"{name}: {found[name]} instead of {wanted}"
        for name, wanted in (RUNS | BESIDES).items()
        if found[name] != wanted
    ]
    everything = [identifier for ids in runs.values() for identifier in ids]
    if len(set(everything)) != len(everything):
        problems.append("a run is there twice")
    pages = {path.stem for path in (site / "data" / "runs").glob("*.js")}
    problems += [f"{i}: no evidence" for i in sorted(set(everything) - pages)]
    problems += [f"{i}: evidence of no run" for i in sorted(pages - set(everything))]
    origins = [report["provenance"], *streaming["origin"]["code"], *lakehouse["origin"]["code"]]
    commits = {origin["commit"] for origin in origins}
    if any(origin["modified"] is not False for origin in origins):
        problems.append("made with code that was not committed")
    if len(commits) != 1 or commit not in (None, *commits):
        problems.append(f"made from {', '.join(map(str, sorted(commits, key=str)))}")
    return problems


def fetch(address: str, directory: Path, attempts: int = 4, pause: float = 5) -> list[str]:
    """Copy a published site, and return what is wrong with the copy."""
    directory.mkdir(parents=True)  # never into something that is there already
    base = address.rstrip("/") + "/"

    def get(name: str) -> bytes:
        for left in reversed(range(attempts)):
            try:
                with urllib.request.urlopen(base + name, timeout=30) as response:
                    return response.read()
            except urllib.error.HTTPError as error:
                if error.code == 404 or not left:
                    raise
            except OSError:
                if not left:
                    raise
            time.sleep(pause)
        raise AssertionError

    def save(name: str) -> None:
        path = directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(get(name))

    try:
        (directory / LIST).write_bytes(get(LIST))
        names = _read(directory / LIST).keys()
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        names = _names_before_there_was_a_list(get)
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(save, names))
    if not (directory / LIST).exists():
        seal(directory)
    return damaged(directory)


def _names_before_there_was_a_list(get) -> set[str]:
    """Version 0.2.0 and earlier: the first page names its files, and the data names the runs."""
    linked = re.findall(r'(?:src|href)="([^"#]+)"', get("index.html").decode())
    names = {"index.html", *linked}
    names |= {n.removesuffix(".js") + ".json" for n in names if n.startswith("data/")}
    for name in sorted(n for n in names if n.startswith("data/") and n.endswith(".json")):
        for run in (json.loads(get(name)) or {}).get("runs", []):
            identifier = run.get("run_id") or run["id"]
            names |= {f"data/runs/{identifier}.{kind}" for kind in ("js", "json")}
    return {_safe(name) for name in names}


def _names(site: Path) -> set[str]:
    files = (path for path in site.rglob("*") if path.is_file() or path.is_symlink())
    return {path.relative_to(site).as_posix() for path in files} - {LIST}


def _read(file: Path) -> dict[str, str]:
    lines = [line.partition("  ") for line in file.read_text().splitlines()]
    if not lines or not all(re.fullmatch(r"[0-9a-f]{64}", h) and name for h, _, name in lines):
        raise ValueError("not a list of files")
    return {_safe(name): digest for digest, _, name in lines}


def _safe(name: str) -> str:
    """Names come from a server. None of them may lead out of the directory."""
    path = PurePosixPath(name)
    if path.is_absolute() or ".." in path.parts or not re.fullmatch(r"[\w./-]+", name):
        raise ValueError(f"not the name of a file of a site: {name!r}")
    return name


def _hash(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()
