"""What the business wants done to the orders, as commands. No table and no file appears here.

An operation has an identity of its own, which the business gives it. It is the unit that must take
effect once, whatever happens to the process that carries it out.
"""

import random
from dataclasses import asdict, dataclass
from datetime import date, timedelta

FIRST_DAY = date(2026, 1, 5)
DAYS = 5


@dataclass(frozen=True)
class Action:
    """One command about one order.

    * ``place``: a new order. Whoever sends it knows that it is new.
    * ``register``: the same, unless the order exists already.
    * ``pay`` and ``cancel``: only for an order that is still open.
    * ``reprice``: adds to the amount of an order that exists. Doing it twice adds twice.
    * ``remove``: deletes the order, if it exists.
    """

    kind: str
    order_id: str
    amount_cents: int = 0  # of a new order, or what reprice adds
    order_date: str | None = None  # of a new order
    prepaid: bool = False  # a new order that is paid already


@dataclass(frozen=True)
class Operation:
    id: str
    actions: tuple[Action, ...]

    def as_dict(self) -> dict:
        return asdict(self)

    @staticmethod
    def from_dict(value: dict) -> "Operation":
        return Operation(value["id"], tuple(Action(**action) for action in value["actions"]))


class _Shop:
    """Makes up orders. The same seed always makes up the same ones."""

    def __init__(self, seed: int) -> None:
        self._random = random.Random(seed)
        self._orders = 0
        self._operations = 0

    def operation(self, *actions: Action) -> Operation:
        self._operations += 1
        return Operation(f"op-{self._operations:04}", actions)

    def new(self, count: int, kind: str = "place", prepaid: int = 0) -> list[Action]:
        actions = []
        for i in range(count):
            self._orders += 1
            day = FIRST_DAY + timedelta(days=self._random.randrange(DAYS))
            amount = self._random.randrange(1_000, 50_000)
            order_id = f"ord-{self._orders:05}"
            actions.append(Action(kind, order_id, amount, day.isoformat(), i < prepaid))
        return actions


def one_after_the_other(seed: int, orders: int) -> list[Operation]:
    """The work of a single writer (F15): eight operations, each a commit.

    ``ADDITION`` is interrupted in most cases. ``CHANGE`` is interrupted where it matters that an
    operation is not the same when it is done twice. Neither touches an order of the other.
    """
    shop = _Shop(seed)
    first = shop.new(orders)
    more = shop.new(orders // 2)
    third = shop.new(orders // 2)
    ids = [action.order_id for action in first + more]
    paid, repriced = ids[: orders // 2], ids[orders // 4 : orders // 4 * 3]
    return [
        shop.operation(*first),
        shop.operation(*more),
        shop.operation(*(Action("pay", i) for i in paid)),
        shop.operation(*third),
        shop.operation(*(Action("remove", i) for i in ids[-2:])),
        # Some are paid, so that losing or repeating them changes the revenue.
        shop.operation(*shop.new(orders // 2, prepaid=orders // 4)),
        shop.operation(
            *(Action("reprice", i, 250) for i in repriced),
            *(Action("pay", a.order_id) for a in third),
        ),
        shop.operation(*shop.new(orders // 2)),
    ]


ADDITION, CHANGE = "op-0006", "op-0007"


@dataclass(frozen=True)
class Encounter:
    """What two writers do at the same time, to a table that ``before`` has filled."""

    before: tuple[Operation, ...]
    first: tuple[Operation, ...]  # of the writer that commits while the other one waits
    second: Operation


def at_the_same_time(work: str, seed: int, orders: int) -> Encounter:
    shop = _Shop(seed)
    placed = shop.new(orders)
    before = shop.operation(*placed)
    ids = [action.order_id for action in placed]
    some, others = ids[:3], ids[3:6]  # in one data file, because one operation wrote them

    def each(kind: str, wanted: list[str], amount: int = 0) -> list[Action]:
        return [Action(kind, order_id, amount) for order_id in wanted]

    match work:
        case "different new orders":
            first, second = [shop.new(3), shop.new(3)], shop.new(3)
        case "the same new order":
            registered = shop.new(2, "register", prepaid=1)
            first, second = [registered], registered
        case "the same orders":
            first, second = [each("pay", some)], each("reprice", some, 500)
        case "different orders of one file":
            first, second = [each("pay", some)], each("reprice", others, 500)
        case "a payment and a cancellation":
            first, second = [each("pay", some)], each("cancel", some)
        case "a removal and a change":
            first, second = [each("remove", some)], each("reprice", some, 500)
        case _:
            raise ValueError(f"unknown work: {work}")
    return Encounter(
        (before,), tuple(shop.operation(*actions) for actions in first), shop.operation(*second)
    )
