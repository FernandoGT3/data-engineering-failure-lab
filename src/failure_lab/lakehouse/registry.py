"""Who is at work on a table, for those who clean it up. Belongs to this lab, not to Iceberg.

It is a table next to those of the catalog. Whoever dies does not sign out, and so an entry does not
say that somebody is alive. It says that nobody has shown the opposite.
"""

from pyiceberg.catalog.sql import SqlCatalog
from sqlalchemy import text

_CREATE = """create table if not exists lab_activity (
    catalog_name varchar(255), who varchar(255), kind varchar(16), detail varchar(255),
    primary key (catalog_name, who))"""


class Registry:
    def __init__(self, catalog: SqlCatalog) -> None:
        self._engine, self._name = catalog.engine, catalog.name

    def create(self) -> None:
        with self._engine.begin() as db:
            if db.dialect.name == "postgresql":
                # "if not exists" does not help two that create the table at the same time.
                db.execute(text("select pg_advisory_xact_lock(hashtext('lab_activity'))"))
            db.execute(text(_CREATE))

    def enter(self, who: str, kind: str, detail: str) -> None:
        self.leave(who)
        self._do(
            "insert into lab_activity values (:catalog, :who, :kind, :detail)",
            who=who,
            kind=kind,
            detail=detail,
        )

    def leave(self, who: str) -> None:
        self._do("delete from lab_activity where catalog_name = :catalog and who = :who", who=who)

    def active(self, kind: str | None = None) -> list[str]:
        """Names, with what they are at. Those of one kind, or all."""
        with self._engine.connect() as db:
            rows = db.execute(
                text("select who, kind, detail from lab_activity where catalog_name = :catalog"),
                {"catalog": self._name},
            ).all()
        return sorted(f"{who} ({detail})" for who, k, detail in rows if kind in (None, k))

    def _do(self, statement: str, **values: str) -> None:
        with self._engine.begin() as db:
            db.execute(text(statement), {"catalog": self._name, **values})
