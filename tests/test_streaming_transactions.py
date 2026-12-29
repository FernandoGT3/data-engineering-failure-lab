"""Source transactions, deletes and snapshots, without Docker.

The logs in ``fixtures/cdc`` are real. PostgreSQL, Debezium and Kafka produced them, with Kafka
Connect killed where the name says so. What is simulated is the order in which partitions arrive,
which Kafka leaves open, and what is left out or altered, which each test says.
"""

import hashlib
import json
from collections import Counter, defaultdict, deque
from dataclasses import replace
from itertools import pairwise
from random import Random

import pytest

from failure_lab.cli import main
from failure_lab.paths import FIXTURES_DIR, REPO_ROOT
from failure_lab.streaming import detection
from failure_lab.streaming.detection import read_records
from failure_lab.streaming.evidence import collect
from failure_lab.streaming.identities import CANDIDATES, study
from failure_lab.streaming.reconciliation import differences
from failure_lab.streaming.records import BOUNDARIES, CONTROL_TOPICS, NOTIFICATIONS, Record
from failure_lab.streaming.reference import expected_state
from failure_lab.streaming.retention import prunable, prune
from failure_lab.streaming.scenarios import CASES, STRATEGIES, TRANSACTIONS
from failure_lab.streaming.tables import CURRENT, KEYS, RELATIONS, digest
from failure_lab.streaming.transactions import open_sink
from failure_lab.streaming.workload import (
    Transaction,
    plan_lifecycle,
    plan_snapshot,
    plan_transactions,
)
from failure_lab.validation import compare_states

LOGS = FIXTURES_DIR / "cdc"
POSITION = "txId, table, position"


def committed(planned: list[Transaction]) -> list[Transaction]:
    """In the order of the commits: some transactions stay open while the next one commits."""
    done, n = list(planned), 0
    while n < len(done) - 1:
        if done[n].commits_after_next:
            done[n], done[n + 1] = done[n + 1], done[n]
            n += 1
        n += 1
    return done


def states(transactions: list[Transaction]) -> list[dict]:
    changes, found = [], [expected_state([])]
    for transaction in transactions:
        changes += transaction.changes
        found.append(expected_state(changes))
    return found


@pytest.fixture(scope="module")
def lifecycle() -> list[Record]:
    return read_records(LOGS / "lifecycle-reemitted.jsonl")


@pytest.fixture(scope="module")
def lifecycle_states() -> list[dict]:
    return states(committed(plan_lifecycle(1, 8)))


@pytest.fixture(scope="module")
def snapshot() -> list[Record]:
    return read_records(LOGS / "snapshot-interrupted.jsonl")


@pytest.fixture(scope="module")
def snapshot_states() -> list[dict]:
    plan = plan_snapshot(1, 8)
    before = committed(plan.before) + committed(plan.during) + committed(plan.down)
    return states([*before, plan.open, *committed(plan.after)])


def shuffled(records: list[Record], seed: int, size: int = 9) -> list[list[Record]]:
    """Groups in one of the orders that Kafka allows: only the order within a partition is kept."""
    rng, waiting = Random(seed), defaultdict(deque)
    for record in records:
        waiting[record.place].append(record)
    order = []
    while waiting:
        place = rng.choice(sorted(waiting))
        for _ in range(min(rng.randint(1, 6), len(waiting[place]))):
            order.append(waiting[place].popleft())
        if not waiting[place]:
            del waiting[place]
    return [order[n : n + size] for n in range(0, len(order), size)]


def written_as(*groups: list[Record]) -> list[list[Record]]:
    """Offsets as if the partitions had been written in this order."""
    counts, found = Counter(), []
    for group in groups:
        found.append([])
        for r in group:
            found[-1].append(replace(r, offset=counts[r.place]))
            counts[r.place] += 1
    return found


def for_strategy(records: list[Record], strategy: str) -> list[Record]:
    if STRATEGIES[strategy].whole_transactions:
        return records
    return [r for r in records if r.table not in CONTROL_TOPICS]


class Consumed:
    """A sink after some groups, and what a reader saw after each of them."""

    def __init__(self, path, strategy: str, groups: list[list[Record]]) -> None:
        self.sink = open_sink(path / f"{strategy}-{len(list(path.iterdir()))}.duckdb", strategy)
        self.seen, self.outcomes = [], Counter()
        for group in groups:
            self.write(group)

    def write(self, group: list[Record]) -> None:
        self.sink.begin()
        self.outcomes += self.sink.write(group)
        self.sink.commit()
        self.seen.append(self.sink.state())


@pytest.fixture
def consume(tmp_path):
    made = []

    def run(strategy: str, groups: list[list[Record]]) -> Consumed:
        made.append(Consumed(tmp_path, strategy, groups))
        return made[-1]

    yield run
    for consumed in made:
        consumed.sink.close()


def equal(one: dict, other: dict, names=RELATIONS) -> bool:
    one, other = digest(one), digest(other)
    return all(one[name] == other[name] for name in names)


# ---------------------------------------------------------------- Identity


def test_a_position_in_a_transaction_identifies_a_change_and_its_copies(lifecycle):
    records = [r for r in lifecycle if r.table in KEYS]
    found = study(records)
    assert found["repeated_records"] > 0
    assert found["candidates"][POSITION] == {"hidden": 0, "repeated": 0}
    assert found["candidates"]["LSN"]["hidden"] > 0  # COPY, and updates of a key
    assert found["observed"]["fields_that_differ_between_copies"].keys() == {"ts_ms"}


def test_an_update_of_a_key_is_a_delete_and_an_insert_with_one_lsn(lifecycle):
    by_lsn = defaultdict(set)
    for r in lifecycle:
        if r.table == "orders" and r.value:
            by_lsn[r.lsn].add((r.value["op"], r.key["order_id"].endswith("-moved")))
    assert {("d", False), ("c", True)} in by_lsn.values()


def test_a_snapshot_has_a_position_that_hides_a_change_from_before_it(snapshot):
    """The source wrote it before the snapshot and committed it after. The LSN tells the former."""
    found = study([r for r in snapshot if r.table in KEYS])
    assert found["candidates"]["highest LSN per topic and key"]["hidden"] > 0
    rows = [r for r in snapshot if r.table in KEYS and r.value and r.value["op"] == "r"]
    assert {r.value["transaction"] for r in rows} == {None}  # no place in any transaction


def test_two_clusters_give_the_same_identity_to_different_changes():
    """Both were new, so their logs and their transaction ids began at the same place."""
    one, other = (
        [r for r in read_records(LOGS / f"{name}.jsonl") if r.table in KEYS and r.value]
        for name in ("another-cluster", "third-cluster")
    )
    for name in (POSITION, "topic, key, LSN"):
        known = {CANDIDATES[name](r): r.value["after"] or r.value["before"] for r in one}
        clashes = [
            r
            for r in other
            if CANDIDATES[name](r) in known
            and known[CANDIDATES[name](r)] != (r.value["after"] or r.value["before"])
        ]
        assert clashes, name


@pytest.mark.parametrize("first", ["another-cluster", "lifecycle-reemitted"])
def test_a_source_that_was_made_again_is_noticed_only_with_transactions(first, consume):
    """Simulated: the second log is appended to the first, as if the topics had been kept."""
    old, new = read_records(LOGS / f"{first}.jsonl"), read_records(LOGS / "third-cluster.jsonl")
    ends = Counter(r.place for r in old)
    new = [replace(r, offset=r.offset + ends[r.place]) for r in new]
    ordered = consume("ordered", [old])
    before = ordered.sink.state()
    ordered.write(new)
    assert ordered.sink.unproven()["conflicts"]
    assert equal(ordered.sink.state(), before)
    # A limit of the simpler strategy, and not a feature: it takes most of the changes for old ones.
    resilient = consume("resilient", [for_strategy(old, "resilient")])
    resilient.outcomes.clear()
    resilient.write(for_strategy(new, "resilient"))
    assert resilient.outcomes["known change"] > resilient.outcomes["written"]


def test_contradicting_records_are_kept_as_evidence_and_stop_the_sink(lifecycle, consume):
    """Altered: one copy of a change says something else than the original."""
    seen = {}
    for record in lifecycle:
        if record.table in KEYS and record.value and record.value["after"]:
            identity = CANDIDATES[POSITION](record)
            if identity in seen:
                break
            seen[identity] = record
    else:
        raise AssertionError("no copy in the log")
    value = json.loads(json.dumps(record.value))
    value["after"]["version"] += 100
    n = lifecycle.index(record)
    altered = [*lifecycle[:n], replace(record, value=value), *lifecycle[n + 1 :]]
    for strategy in TRANSACTIONS:
        consumed = consume(strategy, [altered])
        ((identity, _, found),) = consumed.sink.unproven()["conflicts"]
        assert record.table in identity and str(value["after"]["version"]) in found
        assert not any(consumed.sink.state().values())


def test_the_record_strategies_also_report_what_they_can_see(lifecycle, consume):
    record = next(r for r in lifecycle if r.table == "orders" and r.value)
    value = json.loads(json.dumps(record.value))
    value["after"]["amount_cents"] += 1
    copy = replace(record, offset=record.offset + 1, value=value)
    consumed = consume("resilient", [[record], [copy]])
    assert consumed.sink.unproven()["conflicts"]
    assert equal(consumed.seen[0], consumed.seen[1])


# ---------------------------------------------------------------- F09


@pytest.mark.parametrize("seed", range(5))
def test_ordered_only_ever_shows_states_of_the_source(seed, lifecycle, lifecycle_states, consume):
    consumed = consume("ordered", shuffled(lifecycle, seed))
    known = [digest(state) for state in lifecycle_states]
    places = [known.index(digest(state)) for state in consumed.seen]
    assert places == sorted(places)  # and never goes back
    assert places[-1] == len(known) - 1
    assert consumed.sink.unproven() == {}
    assert consumed.sink.held() == {"changes": 0, "transactions": 0, "rows": 0, "bytes": 0}


def test_whole_transactions_are_not_enough(lifecycle, lifecycle_states, consume):
    known = [digest(state) for state in lifecycle_states]
    impossible = 0
    for seed in range(5):
        consumed = consume("complete", shuffled(lifecycle, seed))
        assert equal(consumed.seen[-1], lifecycle_states[-1])
        impossible += sum(digest(state) not in known for state in consumed.seen)
    assert impossible > 0


def test_an_older_transaction_that_becomes_complete_later_does_not_undo_a_newer_one(
    steady, consume
):
    """Orders are paid while the transactions that placed them still wait for their items."""
    log, _ = steady
    items = [r for r in log if r.table == "order_items"]
    others = [r for r in log if r.table != "order_items"]
    consumed = consume("complete", [others, items])
    truth = states(committed(plan_transactions(detection.SEED, detection.ORDERS)))[-1]
    assert consumed.seen[0]["orders"]
    assert equal(consumed.seen[1], truth)


@pytest.mark.parametrize("first", ["boundaries", "changes"])
def test_metadata_may_come_before_or_after_the_changes(first, lifecycle, lifecycle_states, consume):
    control = [r for r in lifecycle if r.table in CONTROL_TOPICS]
    data = [r for r in lifecycle if r.table in KEYS]
    parts = [control, data] if first == "boundaries" else [data, control]
    consumed = consume("ordered", parts)
    assert equal(consumed.seen[0], lifecycle_states[0])
    assert equal(consumed.seen[1], lifecycle_states[-1])
    assert consumed.outcomes["known BEGIN"] and consumed.outcomes["known END"]


def test_an_end_is_no_proof_that_a_transaction_is_complete(lifecycle, lifecycle_states, consume):
    """Left out: one change, of a transaction in the middle, and its copies."""
    ends = [r for r in lifecycle if r.table == BOUNDARIES and r.value["status"] == "END"]
    tx = ends[len(ends) // 3].value["id"].partition(":")[0]
    victim = next(
        CANDIDATES[POSITION](r)
        for r in lifecycle
        if r.table in KEYS and r.value and r.value["transaction"]["id"].startswith(f"{tx}:")
    )
    kept = [
        r
        for r in lifecycle
        if r.table not in KEYS or r.value is None or CANDIDATES[POSITION](r) != victim
    ]
    consumed = consume("ordered", shuffled(kept, 1))
    known = [digest(state) for state in lifecycle_states]
    assert 0 < known.index(digest(consumed.seen[-1])) < len(known) - 1
    waiting = {t["tx"]: t for t in consumed.sink.unproven()["transactions"]}
    first = waiting.pop(tx)
    assert not first["whole"]
    assert sum(first["received"].values()) == sum(first["expected"].values()) - 1
    assert waiting and all(t["whole"] for t in waiting.values())  # complete, and still held


def test_a_change_without_any_boundary_is_never_published(lifecycle, consume):
    data = [r for r in lifecycle if r.table in KEYS]
    for strategy in TRANSACTIONS:
        consumed = consume(strategy, [data])
        assert not any(consumed.sink.state().values())
        assert all(t["expected"] is None for t in consumed.sink.unproven()["transactions"])


def test_nothing_is_published_across_a_hole_in_the_boundaries(lifecycle, lifecycle_states, consume):
    """Left out: every trace of one transaction. Its neighbours look perfectly complete."""
    ends = [r for r in lifecycle if r.table == BOUNDARIES and r.value["status"] == "END"]
    tx = ends[5].value["id"].partition(":")[0]

    def about(record: Record) -> bool:
        if record.table == BOUNDARIES:
            return record.value["id"].startswith(f"{tx}:")
        if record.table not in KEYS or record.value is None:
            return False
        return record.value["transaction"]["id"].startswith(f"{tx}:")

    consumed = consume("ordered", [[r for r in lifecycle if not about(r)]])
    assert consumed.sink.unproven()["gaps"]
    assert digest(consumed.seen[-1]) in [digest(state) for state in lifecycle_states[:6]]


def test_a_crash_while_publishing_leaves_nothing_behind(lifecycle, lifecycle_states, tmp_path):
    groups = shuffled(lifecycle, 3)
    path = tmp_path / "sink.duckdb"
    sink = open_sink(path, "ordered")
    interrupted = 0
    for group in groups:
        before = sink.state(), sink.positions(), sink.held()

        class Crash(Exception):
            pass

        def crash() -> None:
            raise Crash

        sink.begin()
        try:
            sink.write(group, crash)
            sink.commit()
            continue
        except Crash:  # and nobody commits
            interrupted += 1
        sink.close()
        sink = open_sink(path, "ordered")
        assert (sink.state(), sink.positions(), sink.held()) == before
        sink.begin()
        sink.write(group)
        sink.commit()
    assert interrupted > 3
    assert equal(sink.state(), lifecycle_states[-1])
    sink.close()


# ---------------------------------------------------------------- F10


@pytest.mark.parametrize("strategy", CASES["lifecycle-reemission"].strategies)
def test_deleted_rows_when_changes_and_tombstones_come_again(
    strategy, lifecycle, lifecycle_states, consume
):
    consumed = consume(strategy, [for_strategy(lifecycle, strategy)])
    right = not compare_states(lifecycle_states[-1], consumed.seen[-1], RELATIONS)
    assert right == (strategy in CASES["lifecycle-reemission"].correct)


def test_a_tombstone_that_deletes_removes_rows_that_exist(lifecycle, lifecycle_states, consume):
    consumed = consume("tombstone-deletes", [for_strategy(lifecycle, "tombstone-deletes")])
    found = compare_states(lifecycle_states[-1], consumed.seen[-1], RELATIONS)
    assert {d.kind for d in found if d.relation in KEYS} == {"missing"}


def test_a_deleted_row_does_not_come_back_unless_its_position_was_deleted_too(lifecycle, consume):
    """Read once, and then from the start again at new offsets, but only the insert."""
    gone = next(r for r in lifecycle if r.table == "orders" and r.value and r.value["op"] == "d")
    mine = [r for r in lifecycle if r.table == "orders" and r.key == gone.key]
    until = mine[: mine.index(gone) + 1]
    again = replace(until[0], offset=10_000)
    back = {}
    for strategy in ("resilient", "position-in-row"):
        consumed = consume(strategy, [until, [again]])
        assert consumed.seen[0]["orders"] == []
        back[strategy] = len(consumed.seen[1]["orders"])
    assert back == {"resilient": 0, "position-in-row": 1}


# ---------------------------------------------------------------- F11


@pytest.mark.parametrize("seed", range(5))
def test_a_snapshot_replaces_the_state_and_is_a_state_of_the_source(
    seed, snapshot, snapshot_states, consume
):
    consumed = consume("ordered", shuffled(snapshot, seed, 5))
    for state in consumed.seen:
        assert any(equal(state, known, CURRENT) for known in snapshot_states)
    assert equal(consumed.seen[-1], snapshot_states[-1], CURRENT)
    assert consumed.sink.unproven() == {}


@pytest.mark.parametrize("seed", range(5))
def test_a_second_snapshot_replaces_the_first_and_what_came_after_it(
    seed, snapshot_states, consume
):
    records = read_records(LOGS / "snapshot-repeated.jsonl")
    consumed = consume("ordered", shuffled(records, seed, 5))
    for state in consumed.seen:
        assert any(equal(state, known, CURRENT) for known in snapshot_states)
    assert equal(consumed.seen[-1], snapshot_states[-1], CURRENT)
    assert consumed.sink.unproven() == {}


def test_changes_that_a_snapshot_contains_already_are_not_counted_again(snapshot_states, consume):
    """The rows of both snapshots arrive first. The changes between them are news to nobody."""
    records = read_records(LOGS / "snapshot-repeated.jsonl")
    rows = [
        r
        for r in records
        if r.table == NOTIFICATIONS or (r.table in KEYS and r.value and r.value["op"] == "r")
    ]
    others = [r for r in records if r not in rows]
    consumed = consume("ordered", written_as(rows, others))
    assert any(equal(consumed.seen[0], known, CURRENT) for known in snapshot_states)
    assert equal(consumed.seen[1], snapshot_states[-1], CURRENT)
    how = consumed.sink._db.execute("select distinct how from published").fetchall()
    assert set(how) == {("in a snapshot",), ("published",)}


def test_a_snapshot_that_never_ended_is_not_published_although_its_size_is_right(snapshot, consume):
    """Altered: an earlier snapshot with as many rows as the finished one, but without its last."""
    ends = [
        r.lsn
        for r in snapshot
        if r.table in KEYS and r.value and r.value["source"]["snapshot"] == "last"
    ]
    rows = [r for r in snapshot if r.table in KEYS and r.value and r.lsn == ends[-1]]
    earlier = []
    for r in rows:
        value = json.loads(json.dumps(r.value))
        value["source"] |= {"lsn": r.lsn - 1, "snapshot": "true"}
        earlier.append(replace(r, value=value))
    notices = [r for r in snapshot if r.table == NOTIFICATIONS]
    consumed = consume("ordered", written_as(notices, earlier))
    assert not any(consumed.sink.state().values())
    assert consumed.sink.held()["rows"] == len(earlier)


def test_rows_that_vanish_between_two_snapshots_are_in_no_record(
    snapshot, snapshot_states, consume
):
    changes = [r for r in snapshot if r.table == "orders" and r.value and r.value["op"] != "r"]
    consumed = consume("resilient", [for_strategy(snapshot, "resilient")])
    kept = {row[0] for row in consumed.seen[-1]["orders"]}
    real = {row[0] for row in snapshot_states[-1]["orders"]}
    ghosts = kept - real
    assert ghosts and not real - kept
    assert ghosts.isdisjoint(r.key["order_id"] for r in changes if r.value["op"] == "d")


def test_a_snapshot_after_later_transactions_is_a_conflict(snapshot, consume):
    """Without an order, transactions do not wait for it. Replacing the state would undo them."""
    rows = [r for r in snapshot if r.table in KEYS and r.value and r.value["op"] == "r"]
    consumed = consume("complete", written_as([r for r in snapshot if r not in rows], rows))
    assert consumed.seen[0]["orders"]
    assert "arrived too late" in str(consumed.sink.unproven()["conflicts"])
    assert equal(consumed.seen[0], consumed.seen[1])


def test_a_snapshot_without_its_last_rows_is_not_published(snapshot, consume):
    """Left out: one row that is not the last. Every remaining record looks right."""
    rows = [
        r
        for r in snapshot
        if r.table == "order_items" and r.value and r.value["op"] == "r"
        if r.value["source"]["snapshot"] != "last"
    ]
    consumed = consume("ordered", [[r for r in snapshot if r is not rows[0]]])
    assert not any(consumed.sink.state().values())
    assert {"snapshots", "transactions"} <= consumed.sink.unproven().keys()


def test_changes_wait_for_the_snapshot_before_them(snapshot, consume):
    rows = [r for r in snapshot if r.table in KEYS and r.value and r.value["op"] == "r"]
    others = [r for r in snapshot if r not in rows]
    consumed = consume("ordered", [others])
    assert not any(consumed.sink.state().values())
    notices = [r for r in others if r.table == NOTIFICATIONS]
    assert "COMPLETED" in {r.value["type"] for r in notices}  # that it ended is not enough


# ---------------------------------------------------------------- Reconciliation


@pytest.fixture(scope="module")
def steady() -> tuple[list[Record], dict]:
    point = json.loads(detection.LOG.with_suffix(".point.json").read_text())
    return read_records(detection.LOG), point["signatures"]


def test_a_right_sink_has_the_signatures_that_postgresql_computed(steady, consume):
    log, source = steady
    consumed = consume("ordered", shuffled(log, 0))
    truth = states(committed(plan_transactions(detection.SEED, detection.ORDERS)))[-1]
    assert equal(consumed.seen[-1], truth)
    assert not any(differences(source, consumed.sink.signatures()).values())


def test_a_difference_counts_on_either_side():
    assert differences({"keys": {"a": ""}}, {"keys": {}}) == {"keys": 1}
    assert differences({"keys": {}}, {"keys": {"a": ""}}) == {"keys": 1}
    assert differences({"keys": {"a": 1}}, {"keys": {"a": 2}}) == {"keys": 1}


def test_reading_later_or_earlier_than_the_source_is_not_corruption(steady, consume, tmp_path):
    """The sink signs the state at the point of the source, although it reads on at once."""
    log, _ = steady
    ends = [r for r in log if r.table == BOUNDARIES and r.value["status"] == "END"]
    lsn = int(ends[len(ends) // 2].value["id"].partition(":")[2])
    (tmp_path / "points").mkdir()
    (tmp_path / "points" / "point-middle.json").write_text(
        json.dumps({"label": "middle", "lsn": lsn})
    )
    sink = open_sink(tmp_path / "sink.duckdb", "ordered", tmp_path / "points")
    sink.begin()
    sink.write(log)
    sink.commit()
    at_point, at_end = sink.reconciled()["middle"], sink.signatures()
    sink.close()
    until = [r for r in log if r.table != BOUNDARIES or r.offset <= ends[len(ends) // 2].offset]
    expected = consume("ordered", [until]).sink.signatures()
    assert at_point == expected != at_end


def test_who_notices_a_loss(steady):
    """The whole study is ``failure-lab streaming detection``. These are examples of each kind."""
    records = [r for r in steady[0] if r.table in KEYS and r.value]
    last_of = {(r.table, json.dumps(r.key)): n for n, r in enumerate(records)}
    # A payment that the client asked for twice changes only the version. Nothing follows it.
    n = next(
        n
        for (table, _), n in last_of.items()
        if table == "orders"
        and records[n].value["op"] == "u"
        and records[n].value["before"]["status"] == records[n].value["after"]["status"] == "paid"
    )
    wrong, noticed = detection._try("lost", n)
    assert wrong and "checks of the sink" not in noticed
    assert {"content", "checksum", "versions"} <= noticed
    assert "counts" not in noticed and "keys" not in noticed
    wrong, noticed = detection._try("repeated", n)
    assert wrong and "content" not in noticed and "checks of the sink" in noticed


# ---------------------------------------------------------------- Hypotheses and retention


def test_refuted_hypotheses_stay_visible():
    refuted = {(name, s) for name, case in CASES.items() for s in case.refuted}
    assert refuted == {
        (name, "complete") for name in ("snapshot", "snapshot-interrupted", "snapshot-repeated")
    }
    for name, strategy in refuted:
        assert CASES[name].expected(strategy) != CASES[name].documented(strategy)


def test_only_superfluous_sinks_are_removed_and_only_on_request(tmp_path, capsys):
    def run(capture: str, name: str, held: bool, *without: str):
        directory = tmp_path / capture / "runs" / name
        directory.mkdir(parents=True)
        (tmp_path / capture / "capture.json").write_text("{}")
        (tmp_path / capture / "log.jsonl").write_text("")
        result = json.dumps({"hypothesis": {"held": held, "as_documented": held}})
        files = {"result.json": result, "journal.jsonl": "", "sink.duckdb": "x" * 10}
        for file, text in files.items():
            if file not in without:
                (directory / file).write_text(text)
        return directory

    done = run("1-old", "done", True)
    of_6a = run("1-old", "older", True)  # before results said what was documented
    (of_6a / "result.json").write_text('{"hypothesis": {"held": true}}')
    surprising = run("1-old", "surprising", False)
    unfinished = run("1-old", "unfinished", True, "result.json")
    recent = run("2-new", "done", True)
    command = ["streaming", "prune", "--keep", "1", "--evidence-dir", str(tmp_path)]
    pytest.importorskip("psycopg", reason="the command needs the streaming extra")
    assert main(command) == 0
    assert "nothing was removed" in capsys.readouterr().out
    assert (done / "sink.duckdb").exists()
    assert main([*command, "--apply"]) == 0
    assert not (done / "sink.duckdb").exists() and not (of_6a / "sink.duckdb").exists()
    assert json.loads((done / "pruned.json").read_text())["removed"] == ["sink.duckdb"]
    assert (done / "result.json").exists() and (done / "journal.jsonl").exists()
    for kept in (surprising, unfinished, recent):
        assert (kept / "sink.duckdb").exists()


def test_pruning_needs_neither_services_nor_the_extra(tmp_path):
    assert prunable(tmp_path / "nothing", 0) == []
    with pytest.raises(ValueError):
        prunable(tmp_path, -1)
    assert callable(prune)


def test_the_commit_order_of_the_plan_is_the_one_of_the_log(lifecycle):
    """So that the states above really are the states of the source, in their order."""
    ends = [r for r in lifecycle if r.table == BOUNDARIES and r.value["status"] == "END"]
    unique = dict.fromkeys(int(r.value["id"].partition(":")[2]) for r in ends)
    assert all(a < b for a, b in pairwise(unique))
    counts = {}
    for r in ends:
        collections = r.value["data_collections"]
        counts[int(r.value["id"].partition(":")[2])] = sum(
            c["event_count"] for c in collections if c["data_collection"].split(".")[1] in KEYS
        )
    planned = [len(t.changes) for t in committed(plan_lifecycle(1, 8))]
    assert [n for n in counts.values() if n] == planned


# ---------------------------------------------------------------- Evidence for the Explorer

EVIDENCE = FIXTURES_DIR / "streaming-evidence"  # of real runs, without their sinks


def test_the_explorer_gets_what_the_runs_recorded():
    overview, details = collect(EVIDENCE)
    assert len(overview["runs"]) == len(details) == 5
    for path in EVIDENCE.glob("*/runs/*/result.json"):
        result = json.loads(path.read_text())
        row = next(
            r
            for r in overview["runs"]
            if (r["case"], r["strategy"]) == (result["case"], result["strategy"])
        )
        detail = details[row["id"]]
        assert (row["outcome"], row["hypothesis"]) == (result["outcome"], result["hypothesis"])
        assert row["lag"] == result["attempts"][-1]["lag"] == 0
        assert detail["reconciliation"] == result["reconciliation"]
        assert detail["unproven"] == result["unproven"]
        found = Counter(what for g in detail["groups"] for what in g.get("found") or [])
        assert found["never_in_source"] == result["views"]["never_in_source"]
        last = detail["attempts"][-1]["partitions"]
        assert all(p["read"] == p["end"] == p["confirmed"] for p in last)
        journal = next(e for e in detail["evidence"] if e["path"].endswith("journal.jsonl"))
        content = (path.parent / "journal.jsonl").read_bytes()
        assert journal["sha256"] == hashlib.sha256(content).hexdigest()


def test_the_evidence_shows_where_a_crash_separated_two_commits():
    overview, details = collect(EVIDENCE)
    row = next(r for r in overview["runs"] if r["case"] == "crash-persisted")
    first, second = details[row["id"]]["attempts"]
    behind = [p for p in first["partitions"] if p["confirmed"] < p["written"]]
    assert behind and first["exit_code"] == -9
    starts = {(p["topic"], p["partition"]): p["from"] for p in second["partitions"]}
    assert all(starts[p["topic"], p["partition"]] == p["confirmed"] for p in behind)


def test_damaged_and_foreign_evidence_is_left_out(tmp_path):
    assert collect(tmp_path / "nothing")[0]["runs"] == []
    for name, text in (("a", "{"), ("b", "{}"), ("c", "[]"), ("d", '{"case": "gone"}')):
        run = tmp_path / name / "runs" / "x"
        run.mkdir(parents=True)
        (run / "result.json").write_text(text)
    assert collect(tmp_path)[1] == {}


def test_the_explained_incidents_are_the_ones_of_the_cases():
    overview, _ = collect(EVIDENCE)
    assert {i["id"] for i in overview["incidents"]} == {
        case.incident for case in CASES.values() if case.incident
    }
    for incident in overview["incidents"]:
        assert (REPO_ROOT / incident["document"]).is_file()
