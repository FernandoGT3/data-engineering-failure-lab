"""The delivery contract: what the producer declares, and whether what arrived honours it.

There are three possible verdicts, because "we know it is wrong" and "we cannot tell" call for
different conversations with the producer:

* ``accepted``: the manifest is valid and the files match it;
* ``rejected``: the manifest is valid and proves that the files are missing, short or altered;
* ``unverifiable``: there is no usable manifest, so nothing can be concluded about the files.
"""

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

import duckdb

MANIFEST_NAME = "manifest.json"
MANIFEST_VERSION = 1
SCHEMA_VERSION = 1


@dataclass(frozen=True)
class Verdict:
    status: str
    reasons: tuple[str, ...] = ()


def write_manifest(directory: Path, delivery_id: str, batch_id: str, data: Path, rows: int) -> None:
    """Written by the producer, next to the data and before anything can go wrong in transit."""
    manifest = {
        "manifest_version": MANIFEST_VERSION,
        "schema_version": SCHEMA_VERSION,
        "batch_id": batch_id,
        "delivery_id": delivery_id,
        "record_count": rows,
        "files": [{"name": data.name, "sha256": file_sha256(data), "record_count": rows}],
    }
    (directory / MANIFEST_NAME).write_text(json.dumps(manifest, indent=2) + "\n")


def verify_delivery(directory: Path, batch_id: str) -> Verdict:
    path = directory / MANIFEST_NAME
    if not path.exists():
        return Verdict("unverifiable", ("manifest is missing",))
    try:
        manifest = json.loads(path.read_text())
        problem = _manifest_problem(manifest, batch_id)
    except (ValueError, KeyError, TypeError) as error:
        problem = f"manifest is invalid: {type(error).__name__}"
    if problem:
        return Verdict("unverifiable", (problem,))
    reasons = [r for declared in manifest["files"] for r in _file_problems(directory, declared)]
    return Verdict("rejected", tuple(reasons)) if reasons else Verdict("accepted")


def _manifest_problem(manifest: dict, batch_id: str) -> str | None:
    if manifest["manifest_version"] != MANIFEST_VERSION:
        return f"manifest version {manifest['manifest_version']} is not supported"
    if manifest["schema_version"] != SCHEMA_VERSION:
        return f"schema version {manifest['schema_version']} is not supported"
    if manifest["batch_id"] != batch_id:
        return f"manifest describes {manifest['batch_id']}, not {batch_id}"
    if sum(f["record_count"] for f in manifest["files"]) != manifest["record_count"]:
        return "manifest contradicts itself about the record count"
    if any(not f["sha256"] or Path(f["name"]).name != f["name"] for f in manifest["files"]):
        return "manifest does not identify its files properly"
    return None


def _file_problems(directory: Path, declared: dict) -> list[str]:
    path = directory / declared["name"]
    if not path.exists():
        return [f"{path.name} is missing"]
    if file_sha256(path) == declared["sha256"]:
        return []
    problems = [f"{path.name} does not match its declared hash"]
    # The hash alone proves the problem. The count tells the producer what kind of problem it is.
    try:
        rows = count_rows(path)
    except duckdb.Error:
        problems.append(f"{path.name} is not readable")
    else:
        if rows != declared["record_count"]:
            problems.append(f"{path.name} has {rows} of {declared['record_count']} records")
    return problems


def file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def count_rows(path: Path) -> int:
    with duckdb.connect(config={"threads": 1}) as connection:
        return connection.execute("select count(*) from read_parquet(?)", [str(path)]).fetchone()[0]
