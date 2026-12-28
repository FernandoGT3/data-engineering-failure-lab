"""The versions of the event schema that this pipeline understands.

A hash proves that a file is the one its producer declared. It says nothing about whether the
pipeline can read it correctly. That takes a second agreement, about names, types and meaning, which
is identified by the ``schema_version`` of the manifest.

This is a table in the source code, not a registry: supporting a version is a decision that somebody
makes and reviews. A new version belongs here only if a pipeline written for the previous one still
reads it correctly, which means that it may add optional fields and change nothing else.
"""

from dataclasses import dataclass
from pathlib import Path

import duckdb


@dataclass(frozen=True)
class Field:
    name: str
    type: str  # as DuckDB names it
    required: bool = True


V1 = (
    Field("event_id", "VARCHAR"),
    Field("order_id", "VARCHAR"),
    Field("event_type", "VARCHAR"),
    Field("sequence", "INTEGER"),
    Field("occurred_at", "TIMESTAMP"),
    Field("order_date", "DATE"),
    Field("amount_cents", "BIGINT"),
)

# The new field of version 2 is accepted but not used. It stays available in the landing zone.
CONTRACTS = {
    1: V1,
    2: (*V1, Field("channel", "VARCHAR", required=False)),
}


def schema_problems(data: Path, version: int) -> list[str]:
    """How a file differs from the schema it was declared to have. Empty if it does not."""
    declared = {field.name: field for field in CONTRACTS[version]}
    with duckdb.connect(config={"threads": 1}) as connection:
        described = connection.execute("describe select * from read_parquet(?)", [str(data)])
        observed = {name: type_ for name, type_, *_ in described.fetchall()}
        filled = [n for n, f in declared.items() if f.required and n in observed]
        counts = ", ".join(f'count(*) - count("{name}")' for name in filled) or "0"
        nulls = connection.execute(f"select {counts} from read_parquet(?)", [str(data)]).fetchone()
    problems = [
        f"required field {name} is missing"
        for name, field in declared.items()
        if field.required and name not in observed
    ]
    problems += [
        f"field {name} is {type_}, but version {version} declares {declared[name].type}"
        for name, type_ in observed.items()
        if name in declared and type_ != declared[name].type
    ]
    problems += [
        f"field {name} is not part of version {version}" for name in observed.keys() - declared
    ]
    problems += [
        f"required field {name} is empty in {count} records"
        for name, count in zip(filled, nulls, strict=False)
        if count
    ]
    return sorted(problems)
