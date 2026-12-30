"""What a table remembers about operations, and what everybody who changes it has to do for that.

F17 and F19 showed that a memory is lost through others: a snapshot that does not repeat the mark,
an expiry that does not say what it removes. This is the contract that they have to keep.

Where a memory lives decides who can lose it:

* ``carried`` is in the summaries of snapshots. Who **adds a snapshot** has to repeat the mark of
  the state that it builds on. Who **expires** has to make sure that the newest mark stays.
* ``ledger`` and ``decided`` are properties of the table. Every version of the metadata has them, so
  adding a snapshot, changing the schema or the partitions, and expiring need not do anything for
  them. Who **removes properties** must leave them alone. ``decided`` also names snapshots. Who
  **expires** or **goes back** has to say what became of the operations in them.
* A change of the schema, of the partitions or of properties **creates no snapshot**, and must not
  create one only for this. It takes nothing away from either memory.
* The table says which memory it has, in a property. A writer that relies on another one, on another
  version of this contract, or on none, does not know what the table knows.

It holds for one table, its main branch, one producer that numbers its operations, and for those who
keep to it. Somebody who does not can always destroy the memory. Then the best that can be had is
that the next writer notices, and does nothing. The strategies with ``-checked`` try that.
"""

from failure_lab.lakehouse.trials import table

CHECKED = {
    "carried-checked": "Like carried, if the table says so, and nobody has broken the contract",
    "ledger-checked": "The same for ledger",
    "decided-checked": "The same for decided",
}
# Operations 1 to 8 are done. Something happens to the table. Then all of them are sent again, and
# none may be done twice, or be missing. The outcomes are those of F17: right, undecided, wrong.
CONTINUED = table(
    ("carried", "ledger", "decided", *CHECKED),
    # A fence, a new column, new partitions, an expiry: each of them twice, by tools that keep to
    # it.
    respected=("Everybody keeps to the contract", "right right right right right right"),
    # The mark is one snapshot further down, and is found there. The next commit brings it up again.
    ignored=(
        "Somebody adds a snapshot and does not know the contract",
        "right right right right right right",
    ),
    ignored_and_expired=(
        "The same, and then somebody expires all but the current snapshot",
        "wrong right undecided undecided right undecided",
    ),
    # The snapshots still name their operations. That contradicts an empty ledger.
    entries_removed=(
        "Somebody removes the properties that they do not know",
        "right wrong wrong right undecided undecided",
    ),
    adopted_late=(
        "The operations were done when the table did not have this memory",
        "wrong wrong wrong undecided undecided undecided",
    ),
    # Until 7B, the mark of a rollback did not repeat ``carried``. That is a breach by our own tool.
    # ``ledger`` cannot say that something is to be done again.
    taken_back_and_expired=(
        "6 to 8 are taken back, to be done again, and all but the current snapshot are expired",
        "right wrong right right undecided right",
    ),
)
# About all of them:
#   * A second run of the same administration changes nothing: no new fence if there is nothing to
#     delete, nothing to expire, no new schema, no new partitions.
#   * ``carried`` can say "all up to here" and nothing else. A rollback that drops one operation and
#     repeats a later one cannot be expressed, and the tool refuses it for such a table.
#   * If the snapshot that broke the contract is the only one left, and the table does not say which
#     memory it has, nothing in the table tells it from a table that has never seen an operation.

# --- found out since then -------------------------------------------------------------------------
#
#   * The second of these is wrong, and was noticed while the tool was written. The mark can say
#     that 6 is done with, while 7 and 8 are still to come: "all up to 6". What it cannot say is the
#     opposite: 6 is to be done again, and 7 is not. That is what the tool refuses.
#   * An expiry by our own tool changed the entries of ``ledger`` to ``kept``. The first version of
#     the check took that for a breach. It was a mistake of the check: ``kept`` says that it is
#     done.
