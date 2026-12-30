"""Strategies, faults and hypotheses. The hypotheses were committed before there was a writer.

They were written after reading the specification of Iceberg and the source of PyIceberg 0.12, and
after a look at which files a commit writes. No writer had been interrupted, and no two had met.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field, replace

from failure_lab.lakehouse.contention import Limits
from failure_lab.lakehouse.continuity import CHECKED
from failure_lab.lakehouse.evolution import WRITERS
from failure_lab.lakehouse.history import MEMORIES
from failure_lab.lakehouse.workload import ADDITION, CHANGE

# The moments of one operation. Each is a real event in the process of the writer, see observed.py.
PLANNED, DATA, MANIFESTS, METADATA, SWAPPING, COMMITTED = POINTS = (
    "planned",  # the writer knows what to write. No file exists
    "data-written",  # the data files are complete. No metadata refers to them
    "manifests-written",  # a manifest lists the data files. No snapshot refers to it
    "metadata-written",  # a whole new version of the metadata is there. The catalog has the old one
    "swapping",  # the catalog has the new version in a transaction that is still open
    "committed",  # the catalog has confirmed. The writer has told nobody
)


@dataclass(frozen=True)
class Options:
    """The defaults are the documented experiments, the main matrix."""

    seed: int = 42
    orders: int = 12  # of the first operation. Most others have half as many


@dataclass(frozen=True)
class Strategy:
    """All strategies plan with the same code, and write through the same library."""

    description: str
    # How a writer that starts again finds out what is done already.
    mark: str | None = None  # "before" or "after" the commit, in a file of its own
    doubt: str = "redo"  # what it does about an operation that began and has no mark
    identity: bool = False  # the operation is named in the snapshot that it creates
    # What it does if the table is no longer the one that it planned for.
    conflict: str = "library"  # "library", "resubmit" or "plan again"
    fresh_handle: bool = False  # loads the table again between planning and writing
    split: bool = False  # replaces rows with two commits instead of one
    # Since F17, for those that act like ``conditional``.
    memory: str = "lineage"  # where the name of an operation is looked for, see history.py
    checked: bool = False  # does nothing if the memory contradicts the table, see continuity.py
    limits: Limits | None = None  # when to give up, see contention.py
    columns: str = "by-id"  # how it says which column is which, see evolution.py


STRATEGIES = {
    "mark-first": Strategy("Notes that an operation is done, then commits it", mark="before"),
    "mark-after": Strategy(
        "Commits, then notes it. Repeats an operation that has no note", mark="after"
    ),
    "inspect-files": Strategy(
        "Like mark-after, but first looks for the rows in the files of the storage",
        mark="after",
        doubt="files",
    ),
    "inspect-table": Strategy(
        "Like mark-after, but first looks for the rows in the table", mark="after", doubt="table"
    ),
    "operation-id": Strategy(
        "Names the operation in its snapshot, and leaves conflicts to PyIceberg", identity=True
    ),
    "conditional": Strategy(
        "Like operation-id, but looks, plans and commits against one version of the table, "
        "and starts again if there is another",
        identity=True,
        conflict="plan again",
    ),
    "fresh-handle": Strategy(
        "Like operation-id, but loads the table again before it writes what it had planned",
        identity=True,
        fresh_handle=True,
    ),
    "resubmit": Strategy(
        "Like operation-id, but sends the same rows again if they are refused",
        identity=True,
        conflict="resubmit",
    ),
    "split-commit": Strategy(
        "Like operation-id, but removes old rows in one commit and adds new ones in another",
        identity=True,
        split=True,
    ),
}
# Variants of ``conditional``, for F17, F19 and contention. The matrix of F15 and F16 has none.
_CONDITIONAL = STRATEGIES["conditional"]
VARIANTS = (
    {
        name: replace(_CONDITIONAL, description=description, memory=name)
        for name, description in MEMORIES.items()
    }
    | {
        name: replace(
            _CONDITIONAL,
            description=description,
            memory=name.removesuffix("-checked"),
            checked=True,
        )
        for name, description in CHECKED.items()
    }
    | {
        name: replace(_CONDITIONAL, description=description, columns=name)
        for name, description in WRITERS.items()
    }
    | {
        "bounded": replace(
            _CONDITIONAL,
            description="Like conditional, with limits, pauses and timeouts",
            limits=Limits(),
        ),
        "patient": replace(
            _CONDITIONAL,
            description="Like bounded, but an outage does not use up the attempts",
            limits=Limits(outages_count=False),
        ),
    }
)
BOUNDED = "bounded"
RECOVERY = (
    "mark-first",
    "mark-after",
    "inspect-files",
    "inspect-table",
    "operation-id",
    "conditional",
)
CONCURRENCY = ("operation-id", "fresh-handle", "resubmit", "conditional")


@dataclass(frozen=True)
class Case:
    """``right`` and ``rejected`` are the hypothesis. All other strategies are expected to end wrong

    * right: the table is what the business asked for, or, for two writers, what some order of
      their operations would have given,
    * rejected: a writer said that it could not do its operation, and the table is right without it,
    * wrong: every writer reported success, and the table is something else.
    """

    incident: str | None
    description: str
    right: frozenset[str]
    rejected: frozenset[str] = frozenset()
    # Hypotheses that the experiments refuted, with what happens instead. They stay as they were.
    refuted: Mapping[str, str] = field(default_factory=dict)
    strategies: tuple[str, ...] = RECOVERY
    # F15: which operation is interrupted, and where.
    operation: str | None = None
    point: str | None = None
    reply_lost: bool = False  # the process lives, but the answer of the catalog does not arrive
    # F16: what two writers do, and where the second one waits while the first one commits.
    work: str | None = None
    ending: str = "continues"  # or "killed", or "replaced": another process takes over its work

    def expected(self, strategy: str) -> str:
        if strategy == BOUNDED:
            return "right"  # stated in contention.py, for all cases
        if strategy in self.rejected:
            return "rejected"
        return "right" if strategy in self.right else "wrong"

    def documented(self, strategy: str) -> str:
        return self.refuted.get(strategy) or self.expected(strategy)


def _of(*names: str) -> frozenset[str]:
    return frozenset(names)


_ALL = frozenset(STRATEGIES)
_ASKS_THE_TABLE = _of("inspect-table", "operation-id", "conditional")

# Before the catalog confirms, nothing has happened, whatever is in the storage. So redoing the
# operation is right, and so is not redoing it afterwards. The strategies differ in how they know.
_NOTHING_WRITTEN = _ASKS_THE_TABLE | {"mark-after", "inspect-files"}
_NOT_COMMITTED = _ASKS_THE_TABLE | {"mark-after"}
_COMMITTED = _ASKS_THE_TABLE | {"mark-first", "inspect-files"}

CASES = {
    "healthy": Case(None, "Nobody fails, and nobody else writes", _ALL, strategies=(*STRATEGIES,)),
    "crash-planned": Case(
        "F15",
        "Killed before it writes a file",
        _NOTHING_WRITTEN,
        operation=ADDITION,
        point=PLANNED,
    ),
    "crash-data-written": Case(
        "F15",
        "Killed after the data files, before any metadata",
        _NOT_COMMITTED,
        operation=ADDITION,
        point=DATA,
    ),
    "crash-manifests-written": Case(
        "F15",
        "Killed while it prepares the metadata",
        _NOT_COMMITTED,
        operation=ADDITION,
        point=MANIFESTS,
    ),
    "crash-metadata-written": Case(
        "F15",
        "Killed after the metadata, before it asks the catalog",
        _NOT_COMMITTED,
        operation=ADDITION,
        point=METADATA,
    ),
    "crash-swapping": Case(
        "F15",
        "Killed inside the transaction of the catalog",
        _NOT_COMMITTED,
        operation=ADDITION,
        point=SWAPPING,
    ),
    "crash-committed": Case(
        "F15",
        "Killed right after the catalog confirmed",
        _COMMITTED,
        operation=ADDITION,
        point=COMMITTED,
    ),
    "reply-lost": Case(
        "F15",
        "The catalog commits, and the connection breaks before it can say so",
        _COMMITTED,
        operation=ADDITION,
        point=SWAPPING,
        reply_lost=True,
    ),
    # Its rows do not show whether it was done, and doing it twice is not the same as once.
    "crash-committed-change": Case(
        "F15",
        "The same as crash-committed, for an operation that changes orders",
        _of("mark-first", "operation-id", "conditional"),
        strategies=(*RECOVERY, "split-commit"),
        operation=CHANGE,
        point=COMMITTED,
    ),
    "independent-appends": Case(
        "F16",
        "Both add different orders. The catalog has to choose between two complete versions",
        _ALL,
        strategies=CONCURRENCY,
        work="different new orders",
        point=METADATA,
    ),
    "stale-append": Case(
        "F16",
        "The same, but the second writer has not written anything yet, and is two commits behind",
        _ALL,
        strategies=CONCURRENCY,
        work="different new orders",
        point=PLANNED,
    ),
    "neighbours": Case(
        "F16",
        "They change different orders, whose rows are in the same data file",
        _of("fresh-handle", "resubmit", "conditional"),
        rejected=_of("operation-id"),
        strategies=CONCURRENCY,
        work="different orders of one file",
        point=PLANNED,
    ),
    "same-orders": Case(
        "F16",
        "One pays orders while the other one changes their price",
        _of("conditional"),
        rejected=_of("operation-id"),
        strategies=CONCURRENCY,
        work="the same orders",
        point=PLANNED,
    ),
    "same-orders-late": Case(
        "F16",
        "The same, but the first one commits when the second one has everything written",
        _of("conditional"),
        rejected=_of("operation-id", "fresh-handle"),
        strategies=CONCURRENCY,
        work="the same orders",
        point=METADATA,
    ),
    "stale-premise": Case(
        "F16",
        "One pays orders while the other one cancels them, because they were not paid",
        _of("conditional"),
        rejected=_of("operation-id"),
        strategies=CONCURRENCY,
        work="a payment and a cancellation",
        point=PLANNED,
    ),
    "remove-and-change": Case(
        "F16",
        "One removes orders while the other one changes their price",
        _of("conditional"),
        rejected=_of("operation-id"),
        strategies=CONCURRENCY,
        work="a removal and a change",
        point=PLANNED,
    ),
    # PyIceberg does not check anything for rows that are only added.
    "same-new-order": Case(
        "F16",
        "Both register the same new orders, after looking that they do not exist",
        _of("conditional"),
        strategies=CONCURRENCY,
        work="the same new order",
        point=PLANNED,
    ),
    "killed-writer": Case(
        "F16",
        "The second writer dies inside the transaction of the catalog, and is started again",
        _ALL,
        strategies=CONCURRENCY,
        work="the same orders",
        point=SWAPPING,
        ending="killed",
    ),
    "zombie-writer": Case(
        "F16",
        "A writer hangs, another process does its work, and then the first one goes on",
        _of("conditional"),
        strategies=CONCURRENCY,
        work="different new orders",
        point=METADATA,
        ending="replaced",
    ),
}
# Hypotheses about every case, besides the outcome:
#   * until the catalog has confirmed, readers see the state from before the operation,
#   * readers only ever see states between two operations, except those of split-commit,
#   * no strategy makes a file disappear that the table needs, and none cleans up after a crash,
#   * the outcomes do not depend on the catalog being PostgreSQL or SQLite. Only reply-lost cannot
#     happen in SQLite, which has no connection to lose.
INCIDENTS = {"F15": "interrupted-commit", "F16": "concurrent-writers"}
SCENARIOS = {"healthy": ("healthy",)} | {
    scenario: tuple(name for name, case in CASES.items() if case.incident == incident)
    for incident, scenario in INCIDENTS.items()
}
CELLS = [(name, strategy) for name, case in CASES.items() for strategy in case.strategies]
