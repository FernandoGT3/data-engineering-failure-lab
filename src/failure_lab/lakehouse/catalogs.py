"""The two catalogs of the lab: PostgreSQL in a container of its own, and SQLite in a file.

Everything about containers names the Compose project of this lab. No command here can reach a
container, volume or network of another project.
"""

import json
import os
import secrets
import subprocess
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import DateType, LongType, NestedField, StringType
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError

from failure_lab.lakehouse.tables import NAMESPACE, TABLE
from failure_lab.paths import DEFAULT_ARTIFACTS_DIR, REPO_ROOT

PROJECT = "failure-lab-lakehouse"
COMPOSE_FILE = REPO_ROOT / "infra" / "lakehouse" / "compose.yaml"
STATE_DIR = DEFAULT_ARTIFACTS_DIR / "lakehouse"
PASSWORD_FILE = STATE_DIR / "services.password"
PORT = int(os.environ.get("LAKEHOUSE_POSTGRES_PORT", "35433"))
KINDS = ("postgres", "sqlite")

IDENTIFIER = (NAMESPACE, TABLE)
SCHEMA = Schema(
    NestedField(1, "order_id", StringType(), required=True),
    NestedField(2, "status", StringType(), required=True),
    NestedField(3, "amount_cents", LongType(), required=True),
    NestedField(4, "order_date", DateType(), required=True),
    NestedField(5, "version", LongType(), required=True),
    # Iceberg writes this down for writers such as upsert. It does not enforce it.
    identifier_field_ids=[1],
)


class CatalogError(RuntimeError):
    """The catalog is not there."""


def uri(kind: str, directory: Path, port: int = PORT) -> str:
    """Contains the password, so it is given to processes and never written to the evidence."""
    if kind == "sqlite":
        return f"sqlite:///{directory.absolute()}/catalog.db"
    return f"postgresql+psycopg://lab:{_password()}@127.0.0.1:{port}/lab"


def warehouse(directory: Path) -> str:
    return f"file://{directory.absolute()}/warehouse"


def prepare(name: str, kind: str, directory: Path, properties: dict[str, str]) -> SqlCatalog:
    """A catalog with an empty table. Each run has its own name in it, and its own directory."""
    catalog = SqlCatalog(name, uri=uri(kind, directory), warehouse=warehouse(directory))
    catalog.create_namespace(NAMESPACE)
    catalog.create_table(IDENTIFIER, SCHEMA, properties=properties)
    return catalog


def ensure(kind: str) -> None:
    """The tables of the catalog are created once, before several processes want them at once."""
    if kind == "sqlite":
        return
    address = uri(kind, STATE_DIR)
    try:
        create_engine(address).connect().close()
    except OperationalError as error:
        reason = str(error.orig).strip().splitlines()[0]
        raise CatalogError(
            f"PostgreSQL does not answer ({reason}). Start it with: failure-lab lakehouse up, "
            "or do without it: --catalog sqlite"
        ) from None
    SqlCatalog("setup", uri=address).engine.dispose()


def _password() -> str:
    """Made for this checkout, readable by its owner only, and never part of the evidence."""
    if not PASSWORD_FILE.exists():
        STATE_DIR.mkdir(parents=True, exist_ok=True)
        with open(os.open(PASSWORD_FILE, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as file:
            file.write(secrets.token_urlsafe(24))
    return PASSWORD_FILE.read_text()


def _compose(*arguments: str, capture: bool = False) -> str:
    # The file goes through standard input, because Docker from a snap cannot read every directory.
    done = subprocess.run(
        ["docker", "compose", "--project-name", PROJECT, "--file", "-", *arguments],
        input=COMPOSE_FILE.read_text(),
        env={**os.environ, "LAKEHOUSE_PASSWORD": _password()},
        stdout=subprocess.PIPE if capture else None,
        text=True,
    )
    if done.returncode:
        raise CatalogError(f"docker compose {arguments[0]} failed")
    return done.stdout or ""


def up() -> None:
    _compose("up", "--detach", "--wait", "--wait-timeout", "120")
    ensure("postgres")


def down() -> None:
    """Remove the container and its data. The tables and the evidence of experiments stay."""
    _compose("down", "--volumes")


def status() -> list[dict]:
    lines = _compose("ps", "--all", "--format", "json", capture=True).splitlines()
    return [json.loads(line) for line in lines]
