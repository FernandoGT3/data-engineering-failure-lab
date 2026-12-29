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
