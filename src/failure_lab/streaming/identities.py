"""Which identifiers tell a repeated change from a new one, measured on a real log.

Each record is labelled with the identity that the application gave to its change. A candidate is
then judged by two kinds of mistake:

* **hidden**: different changes that it takes for one. Deduplicating by it loses data.
* **repeated**: records of a known change that it takes for a new one. Deduplicating by it lets
  duplicates through.
"""

import json
from collections import Counter, defaultdict
from collections.abc import Iterable

from failure_lab.streaming.records import Record, change_identity


def _content(record: Record) -> str:
    row = record.value["after"] or record.value["before"]
    values = {name: value for name, value in row.items() if name != "version"}
    return json.dumps([record.value["op"], values], sort_keys=True)


def _key(record: Record) -> str:
    return json.dumps(record.key, sort_keys=True)


def _position(record: Record) -> tuple:
    """Where a change stands in its transaction. A row of a snapshot stands nowhere."""
    if (transaction := record.value.get("transaction")) is None:
        return (record.lsn, record.topic, _key(record))
    tx = transaction["id"].partition(":")[0]
    return (tx, record.topic, transaction["data_collection_order"])


CANDIDATES = {
    "offset": lambda r: r.offset,
    "topic, partition, offset": lambda r: (r.place, r.offset),
    "key": lambda r: (r.topic, _key(r)),
    "key and values": lambda r: (r.topic, _content(r)),
    "txId": lambda r: r.value["source"]["txId"],
    "LSN": lambda r: r.lsn,
    "topic, key, LSN": lambda r: (r.topic, _key(r), r.lsn),
    "txId, table, position": lambda r: _position(r),
}
# The same question for "ignore everything up to the last position seen", which needs less memory.
WATERMARKS = {
    "highest LSN per partition": lambda r: r.place,
    "highest LSN per topic and key": lambda r: (r.topic, _key(r)),
}


def study(log: list[Record]) -> dict:
    records = [r for r in log if r.value is not None]
    changes = {change_identity(r) for r in records}
    return {
        "changes": len(changes),
        "records": len(records),
        "tombstones": len(log) - len(records),
        "repeated_records": len(records) - len(changes),
        "candidates": {name: _judge(f, records) for name, f in CANDIDATES.items()}
        | {name: _judge_watermark(f, records) for name, f in WATERMARKS.items()},
        "observed": _facts(records),
    }


def _judge(candidate, records: list[Record]) -> dict:
    seen, applied = set(), Counter()
    for record in records:
        if (identifier := candidate(record)) not in seen:
            seen.add(identifier)
            applied[change_identity(record)] += 1
    return _mistakes(applied, records)


def _judge_watermark(scope, records: list[Record]) -> dict:
    highest, applied = {}, Counter()
    for record in records:
        if record.lsn > highest.get(scope(record), -1):
            highest[scope(record)] = record.lsn
            applied[change_identity(record)] += 1
    return _mistakes(applied, records)


def _mistakes(applied: Counter, records: list[Record]) -> dict:
    changes = {change_identity(r) for r in records}
    return {"hidden": len(changes - set(applied)), "repeated": applied.total() - len(applied)}


def _facts(records: list[Record]) -> dict:
    """What this log shows about the metadata, as opposed to what the documentation says."""
    copies = defaultdict(list)
    by_lsn, by_transaction = defaultdict(set), defaultdict(set)
    backwards = 0
    previous: dict = {}
    for record in records:
        copies[change_identity(record)].append(record)
        by_lsn[record.lsn].add(change_identity(record))
        by_transaction[record.value["source"]["txId"]].add(change_identity(record))
        backwards += record.lsn < previous.get(record.place, 0)
        previous[record.place] = record.lsn
    repeated = [group for group in copies.values() if len(group) > 1]
    different = Counter()
    for first, *others in repeated:
        for other in others:
            different.update(
                f"source.{name}"
                for name, value in first.value["source"].items()
                if other.value["source"][name] != value
            )
            different.update(
                name
                for name in ("before", "after", "op", "ts_ms")
                if other.value[name] != first.value[name]
            )
    return {
        "operations": dict(Counter(r.value["op"] for r in records)),
        "changes_sharing_an_lsn": sum(len(g) for g in by_lsn.values() if len(g) > 1),
        "most_changes_in_a_transaction": max(map(len, by_transaction.values())),
        "lsn_goes_back_within_a_partition": backwards,
        "changes_with_copies": len(repeated),
        "copies_in_another_partition": sum(len({r.place for r in g}) > 1 for g in repeated),
        "fields_that_differ_between_copies": dict(different),
    }


def repetitions(records: Iterable[Record]) -> dict:
    """What a log contains again. It shows whether an injected repetition took place."""
    seen, copies, snapshots = set(), Counter(), set()
    for record in records:
        if record.value is None:
            continue
        if record.value["op"] == "r":
            snapshots.add(record.lsn)
        elif (identity := (change_identity(record), record.lsn)) in seen:
            copies[record.value["op"]] += 1
        else:
            seen.add(identity)
    return {"copies": dict(sorted(copies.items())), "snapshots": len(snapshots)}


def fault_missing(kind: str, found: dict) -> str | None:
    """Why the hypotheses about this kind of capture cannot be judged on this log."""
    if kind.endswith("reemitted") and not found["copies"]:
        return "nothing was sent again"
    if kind == "lifecycle-reemitted" and "d" not in found["copies"]:
        return "no delete was sent again"
    if kind in ("snapshot-interrupted", "snapshot-repeated") and found["snapshots"] < 2:
        return "there is no second snapshot"
    return None
