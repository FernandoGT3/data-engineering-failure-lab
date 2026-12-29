"""A sink that shows the transactions of the source as a whole, or not at all.

Changes of one transaction arrive over several partitions, in no particular order between them, and
the records that say where it begins and ends arrive over another one. So everything is first held
in tables that no reader looks at, in the same DuckDB transaction as the offsets.

* A transaction is **complete** when its END arrived and, for each table that is consumed, exactly
  the positions 1 to n that END announces are here. END alone proves nothing.
* A snapshot is complete when its last row is here, and as many rows of each table as Debezium said
  it had read. It replaces the state, because rows that are gone are not mentioned.
* The topic of the boundaries has one partition. PostgreSQL hands transactions over in the order in
  which they were committed, so the order of the ENDs is a total order of transactions.

What cannot be proved complete stays held, and ``unproven`` says what and why.
"""

import json
from collections import Counter
from collections.abc import Callable, Iterable
from hashlib import sha256
from pathlib import Path

from failure_lab.streaming.reconciliation import signatures
from failure_lab.streaming.records import BOUNDARIES, NOTIFICATIONS, Record
from failure_lab.streaming.scenarios import STRATEGIES, Strategy
from failure_lab.streaming.sink import Sink
from failure_lab.streaming.workload import KEYS

_SCHEMA = """
create table if not exists held_changes (
    tx text, collection text, position integer, total_order integer, first_after_start boolean,
    record text, fingerprint text, primary key (tx, collection, position)
);
create table if not exists boundaries (
    tx text, status text, commit_lsn bigint, counts text, at_offset bigint,
    primary key (tx, status)
);
create table if not exists published (
    number integer, tx text primary key, commit_lsn bigint, how text
);
-- What was published, change by change, to recognize it when it comes again.
create table if not exists known_changes (
    tx text, collection text, position integer, fingerprint text,
    primary key (tx, collection, position)
);
create table if not exists held_rows (
    snapshot_lsn bigint, collection text, entity text, is_last boolean, record text,
    fingerprint text, primary key (snapshot_lsn, collection, entity)
);
create table if not exists snapshots (snapshot_lsn bigint primary key, how text);
-- What Debezium said about its snapshots, in order.
create table if not exists notices (at_offset bigint primary key, type text, collection text,
    rows_read bigint);
create table if not exists gaps (topic text, partition integer, expected bigint, found bigint);
create table if not exists reconciled (label text primary key, lsn bigint, signatures text);
"""


def fingerprint(record: Record) -> str:
    """What a record says about the row, without what may differ between two copies of it."""
    value = record.value
    said = [value["op"], value["before"], value["after"], record.lsn]
    return sha256(json.dumps(said, sort_keys=True).encode()).hexdigest()[:16]


class TransactionSink(Sink):
    def __init__(self, path: Path, strategy: Strategy, points: Path | None = None) -> None:
        super().__init__(path, strategy)
        self._db.execute(_SCHEMA)
        self._points = points  # where the lab writes the points of the source to compare with
        self.just_published: list[str] = []

    def write(self, records: Iterable[Record], wrote: Callable[[], None] = lambda: None) -> Counter:
        outcomes: Counter = Counter()
        positions = self.positions()
        self._wrote = wrote
        self.just_published = []
        for record in records:
            outcomes[self._hold(record, positions)] += 1
        self._save_positions(positions)
        self._publish_what_is_complete()
        outcomes["published transactions"] = len(self.just_published)
        return +outcomes

    # Receiving

    def _hold(self, record: Record, positions: dict) -> str:
        expected = positions.get(record.place, 0)
        if record.offset < expected:
            return "known offset"
        if record.offset > expected:
            self._db.execute(
                "insert into gaps values (?, ?, ?, ?)",
                [record.topic, record.partition, expected, record.offset],
            )
        positions[record.place] = record.offset + 1
        if record.table == BOUNDARIES:
            return self._hold_boundary(record)
        if record.table == NOTIFICATIONS:
            facts = record.value.get("additional_data") or {}
            self._db.execute(
                "insert into notices values (?, ?, ?, ?)",
                [
                    record.offset,
                    record.value["type"],
                    (facts.get("scanned_collection") or "").rpartition(".")[2],
                    int(facts.get("total_rows_scanned") or 0),
                ],
            )
            return "notice"
        if record.value is None:  # Kafka needs it to compact the topic. The delete came before.
            return "tombstone"
        if record.value["op"] == "r":
            return self._hold_row(record)
        return self._hold_change(record)

    def _hold_boundary(self, record: Record) -> str:
        tx, _, lsn = record.value["id"].partition(":")
        end = record.value["status"] == "END"
        counts = {
            c["data_collection"].rpartition(".")[2]: c["event_count"]
            for c in record.value["data_collections"] or []
        }
        said = (int(lsn), json.dumps(counts, sort_keys=True))
        known = self._db.execute(
            "select commit_lsn, counts from boundaries where tx = ? and status = ?",
            [tx, record.value["status"]],
        ).fetchone()
        if known is None:
            last = self._db.execute("select max(commit_lsn) from boundaries where status = 'END'")
            if end and int(lsn) < (last.fetchone()[0] or 0):
                # Copies go back, but only to transactions that are known. This is another log.
                self._conflict(f"END of transaction {tx}", "the log went back", int(lsn))
                return "conflict"
            self._db.execute(
                "insert into boundaries values (?, ?, ?, ?, ?)",
                [tx, record.value["status"], *said, record.offset],
            )
            return "boundary"
        if known != said:
            self._conflict(f"{record.value['status']} of transaction {tx}", list(known), list(said))
            return "conflict"
        return "known END" if end else "known BEGIN"

    def _hold_change(self, record: Record) -> str:
        transaction = record.value["transaction"]
        identity = [
            transaction["id"].partition(":")[0],
            record.table,
            transaction["data_collection_order"],
        ]
        mine = fingerprint(record)
        known = self._db.execute(
            """select fingerprint from known_changes where tx = $1 and collection = $2
               and position = $3 union all
               select fingerprint from held_changes where tx = $1 and collection = $2
               and position = $3""",
            identity,
        ).fetchone()
        if known is not None:
            if known[0] == mine:
                return "known change"
            self._conflict(" ".join(map(str, identity)), known[0], vars(record))
            return "conflict"
        previous_commit = json.loads(record.value["source"]["sequence"])[0]
        self._db.execute(
            "insert into held_changes values (?, ?, ?, ?, ?, ?, ?)",
            [
                *identity,
                transaction["total_order"],
                previous_commit is None,
                json.dumps(vars(record)),
                mine,
            ],
        )
        return "held"

    def _hold_row(self, record: Record) -> str:
        """A row of a snapshot. It is no change, so it has no place in a transaction."""
        identity = [record.lsn, record.table, json.dumps(record.key, sort_keys=True)]
        mine = fingerprint(record)
        known = self._db.execute(
            "select fingerprint from held_rows"
            " where snapshot_lsn = ? and collection = ? and entity = ?",
            identity,
        ).fetchone()
        if known is not None:
            if known[0] == mine:
                return "known row"
            self._conflict(" ".join(map(str, identity)), known[0], vars(record))
            return "conflict"
        done = self._db.execute(
            "select 1 from snapshots where snapshot_lsn >= ?", [record.lsn]
        ).fetchone()
        if done:
            return "known row"
        self._db.execute(
            "insert into held_rows values (?, ?, ?, ?, ?, ?)",
            [
                *identity,
                record.value["source"]["snapshot"] == "last",
                json.dumps(vars(record)),
                mine,
            ],
        )
        return "held"

    # Publishing

    def _publish_what_is_complete(self) -> None:
        if self._conflicts():
            return  # one of two contradicting records is wrong, and nothing here can tell which
        for lsn in self._complete_snapshots():
            self._publish_snapshot(lsn)
        gap = self._db.execute(
            "select min(expected) from gaps where topic like ?", [f"%.{BOUNDARIES}"]
        ).fetchone()[0]
        ended = self._db.execute(
            """select tx, commit_lsn, counts, at_offset from boundaries where status = 'END'
               and tx not in (select tx from published) order by commit_lsn"""
        ).fetchall()
        for tx, commit_lsn, counts, at_offset in ended:
            whole = self._is_whole(tx, json.loads(counts)) and self._follows(tx, commit_lsn)
            if self._strategy.commit_order:
                # Nothing may be published across a hole in the order, or before what precedes it.
                if not whole or (gap is not None and at_offset >= gap):
                    return
                self._reconcile_before(commit_lsn)
            if whole:
                self._publish(tx, commit_lsn)

    def _is_whole(self, tx: str, counts: dict[str, int]) -> bool:
        return all(
            self._positions_of(tx, table) == list(range(1, n + 1))
            for table, n in counts.items()
            if table in KEYS
        )

    def _positions_of(self, tx: str, table: str) -> list[int]:
        rows = self._db.execute(
            "select position from held_changes where tx = ? and collection = ? order by position",
            [tx, table],
        ).fetchall()
        return [position for (position,) in rows]

    def _follows(self, tx: str, commit_lsn: int) -> bool:
        """The first transaction that is read after a snapshot does not know a previous commit.

        Then the snapshot has to be here first. Otherwise its rows would be missed, and nobody would
        notice, because they arrive over other partitions.
        """
        first = self._db.execute(
            "select bool_or(first_after_start) from held_changes where tx = ?", [tx]
        ).fetchone()[0]
        if not first:
            return True
        previous = self._db.execute(
            "select coalesce(max(commit_lsn), 0) from boundaries where status = 'END'"
            " and commit_lsn < ?",
            [commit_lsn],
        ).fetchone()[0]
        if self._db.execute(
            "select 1 from snapshots where snapshot_lsn between ? and ?", [previous, commit_lsn]
        ).fetchone():
            return True
        return previous == 0 and self._began_without_rows()

    def _began_without_rows(self) -> bool:
        """Whether there was nothing to read when the capture began, or it was told not to."""
        rows = 0
        for type_, collection, rows_read in self._notices():
            if type_ in ("SKIPPED", "COMPLETED"):
                return rows == 0
            rows += rows_read if collection in KEYS else 0
        return False

    def _notices(self) -> list[tuple[str, str, int]]:
        return self._db.execute(
            "select type, collection, rows_read from notices order by at_offset"
        ).fetchall()

    def _publish(self, tx: str, commit_lsn: int) -> None:
        superseded = self._db.execute(
            "select 1 from snapshots where snapshot_lsn >= ?", [commit_lsn]
        ).fetchone()
        if not superseded:  # otherwise the rows of the snapshot already contain it
            for (record,) in self._db.execute(
                "select record from held_changes where tx = ? order by total_order", [tx]
            ).fetchall():
                change = Record(**json.loads(record))
                # Out of order, a later transaction may have written this row before.
                newest = self._strategy.commit_order or self._is_news(change)
                self._apply(change, newest)
                self._wrote()
        self._db.execute(
            """insert into known_changes
               select tx, collection, position, fingerprint from held_changes where tx = ?""",
            [tx],
        )
        self._db.execute("delete from held_changes where tx = ?", [tx])
        self._mark(tx, commit_lsn, "in a snapshot" if superseded else "published")

    def _mark(self, tx: str, commit_lsn: int, how: str) -> None:
        self._db.execute(
            "insert into published select count(*) + 1, ?, ?, ? from published",
            [tx, commit_lsn, how],
        )
        self.just_published.append(tx)

    def _completed_scans(self) -> list[dict[str, int]]:
        """Rows by table, for each snapshot that Debezium finished."""
        done, scan = [], {}
        for type_, collection, rows_read in self._notices():
            if type_ == "STARTED":
                scan = {}
            elif type_ == "TABLE_SCAN_COMPLETED" and collection in KEYS:
                scan[collection] = rows_read
            elif type_ == "COMPLETED":
                done.append(scan)
        return done

    def _complete_snapshots(self) -> list[int]:
        scans = [{t: n for t, n in scan.items() if n} for scan in self._completed_scans()]
        found = self._db.execute(
            "select snapshot_lsn from held_rows group by all having bool_or(is_last) order by all"
        ).fetchall()
        return [lsn for (lsn,) in found if self._rows_of(lsn) in scans]

    def _rows_of(self, lsn: int) -> dict[str, int]:
        return dict(
            self._db.execute(
                "select collection, count(*) from held_rows where snapshot_lsn = ? group by all",
                [lsn],
            ).fetchall()
        )

    def _publish_snapshot(self, lsn: int) -> None:
        later = self._db.execute(
            "select tx from published where commit_lsn > ? and how = 'published'", [lsn]
        ).fetchall()
        if later:
            self._conflict(f"snapshot {lsn}", "arrived too late", [tx for (tx,) in later])
            return
        for table in ("orders", "order_items", "daily_totals", "entity_positions"):
            self._db.execute(f"delete from {table}")
        for (record,) in self._db.execute(
            "select record from held_rows where snapshot_lsn = ?", [lsn]
        ).fetchall():
            self._apply(Record(**json.loads(record)), newest=True)
            self._wrote()
        # Rows of an earlier snapshot that never ended are not needed any more.
        self._db.execute(
            """insert into snapshots select snapshot_lsn,
               case when snapshot_lsn = $1 then 'published' else 'abandoned' end
               from held_rows where snapshot_lsn <= $1 group by snapshot_lsn""",
            [lsn],
        )
        self._db.execute("delete from held_rows where snapshot_lsn <= ?", [lsn])

    def _reconcile_before(self, commit_lsn: int) -> None:
        """Sign the state at each point of the source that lies right before this transaction."""
        for path in sorted(self._points.glob("point-*.json")) if self._points else ():
            point = json.loads(path.read_text())
            known = "select 1 from reconciled where label = ?"
            if (
                point["lsn"] < commit_lsn
                and not self._db.execute(known, [point["label"]]).fetchone()
            ):
                found = signatures(lambda q: self._db.execute(q).fetchall(), "duckdb")
                self._db.execute(
                    "insert into reconciled values (?, ?, ?)",
                    [point["label"], point["lsn"], json.dumps(found)],
                )

    # Reporting

    def held(self) -> dict[str, int]:
        """The price of waiting: what is here, and cannot be shown yet."""
        return dict(
            zip(
                ("changes", "transactions", "rows", "bytes"),
                self._db.execute(
                    """select (select count(*) from held_changes),
                              (select count(distinct tx) from held_changes),
                              (select count(*) from held_rows),
                              (select coalesce(sum(length(record)), 0) from (
                                   select record from held_changes union all
                                   select record from held_rows))"""
                ).fetchone(),
                strict=True,
            )
        )

    def unproven(self) -> dict[str, list]:
        """Why the sink cannot say that it has everything, although nothing more will arrive."""
        found = super().unproven()
        waiting = []
        for tx, counts in self._db.execute(
            """select tx, any_value(counts) filter (status = 'END') from (
                   select tx, status, counts from boundaries
                   union all select distinct tx, null, null from held_changes)
               where tx not in (select tx from published) group by tx order by tx"""
        ).fetchall():
            expected = json.loads(counts) if counts else None
            here = {table: len(self._positions_of(tx, table)) for table in KEYS}
            waiting.append(
                {
                    "tx": tx,
                    "expected": expected and {t: n for t, n in expected.items() if t in KEYS},
                    "received": {t: n for t, n in here.items() if n},
                    "whole": expected is not None and self._is_whole(tx, expected),
                }
            )
        for name, rows in (
            ("transactions", waiting),
            (
                "snapshots",
                self._db.execute(
                    "select snapshot_lsn, count(*) from held_rows group by all order by all"
                ).fetchall(),
            ),
            (
                "gaps",
                self._db.execute(
                    "select * from gaps where topic like ?", [f"%.{BOUNDARIES}"]
                ).fetchall(),
            ),
        ):
            if rows:
                found[name] = rows
        return found

    def reconciled(self) -> dict[str, dict]:
        rows = self._db.execute("select label, signatures from reconciled").fetchall()
        return {label: json.loads(found) for label, found in rows}


def open_sink(path: Path, strategy_name: str, points: Path | None = None) -> Sink:
    strategy = STRATEGIES[strategy_name]
    if strategy.whole_transactions:
        return TransactionSink(path, strategy, points)
    return Sink(path, strategy)
