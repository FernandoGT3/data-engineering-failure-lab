"""F19: hypotheses about expiring snapshots, and about deleting files that nobody refers to.

PyIceberg 0.12 expires snapshots in the metadata, and deletes no file. It has nothing for orphans.
What deletes files here belongs to this lab, and says nothing about the procedures of other engines.

``CLEANED``: which files may go? A result is

* right: everything that somebody needed is still there. What was left behind is reported apart, for
  a strategy that deletes nothing is safe and useless,
* deferred: the strategy said that it cannot show that it is safe, and deleted nothing,
* wrong: something is gone that the current snapshot, a retained one, a reader, or the commit of a
  writer that was still alive needed.

``FORGOTTEN``: what do the strategies of F17 still know when the snapshots are gone?
"""

from failure_lab.lakehouse.history import MEMORIES
from failure_lab.lakehouse.trials import table

WINDOW = 1.5  # seconds. Real ones are days. What matters is that a writer can be slower
CLEANERS = {
    "current-only": "Keeps the files of the current snapshot",
    "unreferenced": "Keeps the files of all snapshots in the metadata",
    "older-than": "The same, and files that are younger than a window",
    "by-report": "Deletes the files of attempts that failed, or were silent for the window",
    "leases": "Like unreferenced, but only if no writer and no reader is registered as active",
    "fenced": "Lists the files, makes every commit that has begun impossible, and then deletes",
    "delete-first": "Like unreferenced, but deletes files before it expires their snapshots",
}
CLEANED = table(
    tuple(CLEANERS),
    # Its registration stays, because nobody was left to remove it.
    dead_writer=(
        "A writer was killed during a commit. Another one has done its work since",
        "wrong right right right deferred right -",
    ),
    young_writer=(
        "A writer has written everything, and is about to ask the catalog",
        "wrong wrong right right deferred right -",
    ),
    late_writer=(
        "The same, but it hangs for longer than the window, and then goes on",
        "wrong wrong wrong wrong deferred right -",
    ),
    # A commit that is refused is repeated by the library, with the same data files. A fence does
    # not hold it. The strategy sees that in the properties of the table.
    late_writer_repeats=(
        "The same, and PyIceberg repeats its commits by itself",
        "wrong wrong wrong wrong deferred deferred -",
    ),
    published_unheard=(
        "A writer was killed after the catalog had confirmed, and before it could say so",
        "wrong right right wrong deferred right -",
    ),
    # A reader cannot be fenced, because it does not commit.
    old_reader=(
        "A reader is at work on a snapshot that is then expired",
        "wrong wrong wrong right deferred deferred -",
    ),
    killed_cleaner=(
        "The maintenance itself is killed between its two steps, and started again",
        "- right right - right right wrong",
    ),
)

FORGOTTEN = table(
    tuple(MEMORIES),
    # ``decided`` notes which operations are in effect before their snapshots go, in the same commit
    expired=("All but the current snapshot are expired", "wrong wrong right right right"),
    # Now it finds the name of a snapshot that is gone. Was it expired, or taken back before that?
    expired_by_others=("The same, without that note", "wrong wrong right right undecided"),
    taken_back_and_expired=(
        "6 to 8 are withdrawn for good, and then all but the current snapshot are expired",
        "wrong wrong wrong right right",
    ),
)
# About all of them:
#   * Expiring snapshots does not make a table smaller on disk.
#   * A writer whose files were deleted still gets its commit confirmed. Iceberg does not look for
#     the files. The damage shows when somebody reads.
#   * If a table keeps the snapshot of an operation with a tag, but expires one between it and the
#     current one, ``lineage`` does not find the operation, because expiring cuts the lineage.
#   * A fence that only changes a property of the table holds nobody back.
#   * After a plain rollback to the snapshot from before the fence, the fence is gone.
#   * ``ledger`` and ``decided`` make each version of the metadata larger with each operation, and
#     ``carried`` does not.
