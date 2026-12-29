"""What the store does to its database: transactions, fully determined by (seed, orders).

This is the source of the truth. Each change carries the values that the application meant to write,
so what should reach the sink is known without looking at PostgreSQL, Debezium or Kafka.
"""

import random
from dataclasses import dataclass, field

from failure_lab.domain import OrderEvent
from failure_lab.generator import generate_batches

UPDATES = ("quantity", "add", "remove", "twice", "revert")
KEYS = {"orders": ("order_id",), "order_items": ("order_id", "line")}


@dataclass(frozen=True)
class Change:
    """One row written by the application.

    ``version`` counts the changes of one entity, and is never used twice for it. With the table and
    the key it is the identity that the application gives to a change. CDC does not transport it as
    an identity, so consumers cannot rely on it; the lab uses it to tell changes apart.
    """

    table: str
    op: str  # c | u | d, as Debezium names them
    before: dict | None
    after: dict | None

    @property
    def row(self) -> dict:
        return self.after if self.after is not None else self.before

    @property
    def key(self) -> tuple:
        return tuple(self.row[column] for column in KEYS[self.table])

    @property
    def identity(self) -> tuple:
        return (self.table, *self.key, self.op == "d", self.row["version"])


@dataclass(frozen=True)
class Transaction:
    kind: str
    changes: tuple[Change, ...]
    # Written before the next transaction, but committed after it. The two never share an entity.
    commits_after_next: bool = False

    @property
    def changes_keys(self) -> bool:
        """Then the changes come in pairs, and each pair is one ``update`` of a row."""
        return self.kind == "rekey"


@dataclass
class _Store:
    rng: random.Random
    orders: dict[str, dict] = field(default_factory=dict)
    items: dict[str, dict[int, dict]] = field(default_factory=dict)
    lines: dict[str, int] = field(default_factory=dict)  # last line number given, never reused
    kinds: list[str] = field(default_factory=list)

    def place(self, event: OrderEvent) -> Transaction:
        order_id = event.order_id
        self.items[order_id], self.lines[order_id] = {}, 0
        added = [self._add_item(order_id) for _ in range(self.rng.randint(2, 4))]
        self.orders[order_id] = after = {
            "order_id": order_id,
            "status": "placed",
            "amount_cents": self._amount(order_id),
            "order_date": event.order_date,
            "version": 1,
        }
        return Transaction("place", (Change("orders", "c", None, after), *added))

    def update(self, order_id: str) -> list[Transaction]:
        if not self.kinds:  # each kind once before any is repeated, so that all of them happen
            self.kinds = self.rng.sample(UPDATES, len(UPDATES))
        kind = self.kinds.pop()
        if kind == "add":
            item = self._add_item(order_id)
            return [Transaction(kind, (item, self._change_order(order_id)))]
        if kind == "remove" and len(self.items[order_id]) > 1:
            line = self.rng.choice(sorted(self.items[order_id]))
            removed = Change("order_items", "d", self.items[order_id].pop(line), None)
            return [Transaction(kind, (removed, self._change_order(order_id)))]
        line = self.rng.choice(sorted(self.items[order_id]))
        before = self.items[order_id][line]["quantity"]
        first = self._set_quantity(order_id, line, before + self.rng.randint(1, 3))
        if kind == "twice":  # one transaction changes the same rows two times
            second = self._set_quantity(order_id, line, before + 5)
            return [Transaction(kind, first + second)]
        if kind == "revert":  # and then the old values again, which is a new change
            back = self._set_quantity(order_id, line, before)
            return [Transaction("quantity", first), Transaction(kind, back)]
        return [Transaction("quantity", first)]

    def close(self, order_id: str, status: str) -> list[Transaction]:
        done = [Transaction(status, (self._change_order(order_id, status=status),))]
        if self.rng.random() < 0.3:  # the client did not see the answer, and asks again
            done.append(Transaction("repeated", (self._change_order(order_id, status=status),)))
        return done

    def erase(self, order_ids: list[str]) -> Transaction:
        changes = []
        for order_id in order_ids:
            items = self.items.pop(order_id)
            changes += [Change("order_items", "d", items[line], None) for line in sorted(items)]
            changes.append(Change("orders", "d", self.orders.pop(order_id), None))
        return Transaction("erase", tuple(changes))

    def erase_and_restore(self, order_id: str) -> tuple[Transaction, Transaction]:
        """The same identities come back later. Their versions go on, they do not start again."""
        order, items = self.orders[order_id], self.items[order_id]
        erased = self.erase([order_id])
        self.items[order_id] = {
            n: {**row, "version": row["version"] + 1} for n, row in items.items()
        }
        self.orders[order_id] = {**order, "version": order["version"] + 1}
        restored = [Change("order_items", "c", None, r) for r in self.items[order_id].values()]
        order_back = Change("orders", "c", None, self.orders[order_id])
        return erased, Transaction("restore", (order_back, *restored))

    def rekey(self, order_id: str, new_id: str) -> Transaction:
        """Debezium turns the update of a key into a delete, a tombstone and an insert."""
        order, items = self.orders.pop(order_id), self.items.pop(order_id)
        self.lines[new_id] = self.lines.pop(order_id)
        self.orders[new_id] = {**order, "order_id": new_id, "version": 1}
        self.items[new_id] = {n: {**r, "order_id": new_id, "version": 1} for n, r in items.items()}
        pairs = [("orders", order, self.orders[new_id])]
        pairs += [("order_items", items[n], self.items[new_id][n]) for n in sorted(items)]
        return Transaction(
            "rekey",
            tuple(
                change
                for table, old, new in pairs
                for change in (Change(table, "d", old, None), Change(table, "c", None, new))
            ),
        )

    def _add_item(self, order_id: str) -> Change:
        self.lines[order_id] += 1
        after = {
            "order_id": order_id,
            "line": self.lines[order_id],
            "sku": f"sku-{self.rng.randint(1, 40):03d}",
            "quantity": self.rng.randint(1, 5),
            "unit_price_cents": self.rng.randrange(200, 9_000),
            "version": 1,
        }
        self.items[order_id][after["line"]] = after
        return Change("order_items", "c", None, after)

    def _set_quantity(self, order_id: str, line: int, quantity: int) -> tuple[Change, Change]:
        before = self.items[order_id][line]
        after = {**before, "quantity": quantity, "version": before["version"] + 1}
        self.items[order_id][line] = after
        return Change("order_items", "u", before, after), self._change_order(order_id)

    def _change_order(self, order_id: str, **values) -> Change:
        before = self.orders[order_id]
        after = {
            **before,
            "amount_cents": self._amount(order_id),
            "version": before["version"] + 1,
            **values,
        }
        self.orders[order_id] = after
        return Change("orders", "u", before, after)

    def _amount(self, order_id: str) -> int:
        rows = self.items[order_id].values()
        return sum(row["quantity"] * row["unit_price_cents"] for row in rows)


def plan_transactions(seed: int, orders: int) -> list[Transaction]:
    store = _Store(random.Random(f"cdc/{seed}/{orders}"))
    done: list[Transaction] = []
    cancelled: list[str] = []
    for event in generate_batches(seed, orders, 1)[0].events:
        if event.event_type == "order_placed":
            done.append(store.place(event))
        elif event.event_type == "order_updated":
            done += store.update(event.order_id)
        else:
            done += store.close(event.order_id, event.event_type.removeprefix("order_"))
            if event.event_type == "order_cancelled":
                cancelled.append(event.order_id)
        if len(cancelled) == 2:  # one transaction for several orders
            done.append(store.erase(cancelled))
            cancelled = []
    paid = [order_id for order_id, row in store.orders.items() if row["status"] == "paid"]
    done.append(store.erase([*cancelled, *paid[:1]]))
    return _with_overlaps(done, store.rng)


def _placed(store: _Store, seed: int, orders: int) -> tuple[list[str], list[Transaction]]:
    events = generate_batches(seed, orders, 1)[0].events
    placed = [e for e in events if e.event_type == "order_placed"]
    return [e.order_id for e in placed], [store.place(e) for e in placed]


def plan_lifecycle(seed: int, orders: int) -> list[Transaction]:
    """Orders that are deleted, come back, are replaced at once, or get another identity."""
    store = _Store(random.Random(f"lifecycle/{seed}/{orders}"))
    ids, placed = _placed(store, seed, orders)
    steps: list[list[Transaction]] = []
    for n, order_id in enumerate(ids):
        line = min(store.items[order_id])
        quantity = store.items[order_id][line]["quantity"]
        twice = [c for q in (1, 2) for c in store._set_quantity(order_id, line, quantity + q)]
        mine = [Transaction("twice", tuple(twice)), *store.close(order_id, "paid")]
        if n % 4 == 0:  # gone, and back in another transaction
            mine += store.erase_and_restore(order_id)
        elif n % 4 == 1:  # gone and back in one transaction
            gone, back = store.erase_and_restore(order_id)
            mine.append(Transaction("replace", gone.changes + back.changes))
        elif n % 4 == 2:
            mine.append(store.rekey(order_id, f"{order_id}-moved"))
        else:  # gone for good
            mine.append(store.erase([order_id]))
        steps.append(mine)
    done = list(placed)
    while any(steps):  # one step of each order in turn, so that their transactions interleave
        done += [mine.pop(0) for mine in steps if mine]
    # The orders that came back are left alone, so that nothing repairs what happened to them.
    moved = [order_id for order_id in store.orders if order_id.endswith("-moved")]
    done += [t for order_id in moved for t in store.update(order_id)]
    return _with_overlaps(done, store.rng)


@dataclass(frozen=True)
class SnapshotPlan:
    """What happens around a snapshot, by the moment at which it happens."""

    before: list[Transaction]  # there is no capture yet
    during: list[Transaction]  # the first snapshot is being read, or was just read
    down: list[Transaction]  # Kafka Connect is dead, if it dies at all
    open: Transaction  # written before the last snapshot, and committed after it
    after: list[Transaction]


def plan_snapshot(seed: int, orders: int) -> SnapshotPlan:
    store = _Store(random.Random(f"snapshot/{seed}/{orders}"))
    ids, before = _placed(store, seed, orders)
    late = before.pop()  # it does not exist when the snapshot begins
    ids.pop()
    before += [t for order_id in ids for t in store.close(order_id, "paid")]
    deleted_during, deleted_down, held, *others = ids

    def updates(some: list[str]) -> list[Transaction]:
        return [t for order_id in some for t in store.update(order_id)]

    third = len(others) // 3
    during = [*updates(others[:third]), store.erase([deleted_during]), late]
    down = [*updates(others[third : 2 * third]), store.erase([deleted_down])]
    line = min(store.items[held])
    more = store.items[held][line]["quantity"] + 1
    open_ = Transaction("quantity", store._set_quantity(held, line, more))
    return SnapshotPlan(before, during, down, open_, updates(others))


def _with_overlaps(planned: list[Transaction], rng: random.Random) -> list[Transaction]:
    """Let some transactions stay open while the next one starts and commits."""
    result = list(planned)
    for n in range(len(result) - 1):
        free = {c.row["order_id"] for c in result[n].changes}.isdisjoint(
            c.row["order_id"] for c in result[n + 1].changes
        )
        if free and not (n and result[n - 1].commits_after_next) and rng.random() < 0.2:
            result[n] = Transaction(result[n].kind, result[n].changes, commits_after_next=True)
    return result
