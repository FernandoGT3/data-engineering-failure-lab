"""F17: hypotheses about going back, and about asking a table for its past.

Three questions, each with strategies of its own:

``RESENT``: A table went back to an earlier snapshot. The producer sends all of its operations again
    as producers do after an incident. Which of them have to be done? The strategies are all like
    ``conditional``, and differ in where they look for what is done.
``ASKED``: What did readers see at a moment in the past?
``FOLLOWED``: Somebody downstream has already used a state that was then taken back.

A result is

* right: the table, the answer or the copy is what the reference says, and so is what was reported,
* undecided: the strategy said that it cannot know, and changed nothing,
* wrong: it reported success or gave an answer, and that is not the truth.

The reference has the commands of the business and what was decided about them. The strategies only
have the table. What a rollback was meant for is not in the table, unless somebody writes it there.
"""

from failure_lab.lakehouse.trials import table

MEMORIES = {
    "any-snapshot": "Done, if any snapshot in the metadata has the name of the operation",
    "lineage": "Done, if the current snapshot or one of its ancestors has it, as in F15 and F16",
    "carried": "Each snapshot repeats how far its producer had come. Asks the current one",
    "ledger": "A property of the table for each operation, set in the same commit as its rows",
    "decided": "Like ledger, and a rollback writes down what is to happen with what it takes back",
}
# Operations 1 to 8 are done, and 6 turns out to be wrong. The table goes back to the snapshot of 5.
# ``decided`` goes back with a tool that adds a snapshot with the decision, in the same commit. The
# others have nothing that could take a decision, and use ``rollback_to_snapshot`` of PyIceberg.
RESENT = table(
    tuple(MEMORIES),
    # The usual case: 6 must not come back, and 7 and 8 must.
    one_was_wrong=("Drop 6, do 7 and 8 again", "wrong wrong wrong wrong right"),
    all_again=(
        "The rollback repaired something else. Do 6 to 8 again",
        "wrong right right wrong right",
    ),
    none_again=("6 to 8 are withdrawn for good", "right wrong wrong right right"),
    # Everybody uses the plain rollback. Then no strategy can know, and one of them can say so.
    nobody_decided=("Nobody wrote down what is to happen", "wrong wrong wrong wrong undecided"),
    # A writer has planned 6 on top of 5, and hangs. Another process does 6, and it is withdrawn.
    # Then the first one goes on. After a plain rollback, the current snapshot is again the one that
    # it knows, so the comparison that protected ``conditional`` in F16 finds nothing.
    hung_writer=(
        "6 is withdrawn, and an old attempt at it wakes up",
        "wrong wrong wrong wrong right",
    ),
)

PAST = {
    "by-timestamp": "snapshot_as_of_timestamp of PyIceberg, which reads the history of the table",
    "by-lineage": "The last ancestor of the current snapshot before that moment, as in "
    "rollback_to_timestamp",
    "by-version": "The version of the metadata that was the newest one at that moment",
}
ASKED = table(
    tuple(PAST),
    between_operations=("Nothing was going on", "right right right"),
    # Replacing rows is two snapshots in one commit. Nobody could ever see the first one.
    inside_an_operation=("Between the two snapshots of one commit", "wrong wrong right"),
    before_a_rollback=("While the wrong publication was current", "right wrong right"),
    after_a_rollback=("After the table had gone back", "right right right"),
    # PyIceberg removes the entry of an expired snapshot from the history and leaves the older ones,
    # so an older snapshot seems to have been current for longer.
    expired=("The snapshot of that moment has been expired", "wrong undecided right"),
    expired_and_cleaned=("The same, and its files were deleted", "wrong undecided undecided"),
    # The time of a snapshot is taken when it is made, and not when the catalog accepts it.
    published_late=("A snapshot was ready, and its commit took place later", "wrong wrong wrong"),
)

FOLLOWERS = {
    "newer-snapshots": "Applies the changes of each snapshot that is newer than the last one seen",
    "by-lineage": "The same, if the last one seen is an ancestor. Otherwise compares both states",
    "compare-all": "Reads the whole table each time, and compares it with its own copy",
}
FOLLOWED = table(
    tuple(FOLLOWERS),
    nothing_happened=("Two looks at a table that only goes on", "right right right"),
    taken_back=("6 to 8 were seen, taken back, and 9 was added", "wrong right right"),
    taken_back_and_expired=(
        "The same, and the snapshots that were taken back are gone",
        "wrong undecided right",
    ),
    expired_in_between=(
        "Nothing was taken back, but the last one seen is gone",
        "wrong undecided right",
    ),
)
# About all of them:
#   * A reader that holds a snapshot keeps its state, whatever the table goes back to.
#   * What a consumer has told others cannot be taken back by the table. It can only be corrected,
#     and only by a consumer that notices.
#   * A rollback is refused if somebody has committed since it was planned. PyIceberg does not
#     repeat it, unlike an append.
#   * rollback_to_snapshot accepts a snapshot that was never current, and so publishes for the first
#     time a state that nobody meant.

# --- found out since then -------------------------------------------------------------------------
#
# A table counts its snapshots, and a rollback does not count back. An attempt from before the
# rollback comes with a number that has been used, and PyIceberg refuses it. So the comparison of
# snapshots finds nothing, as predicted, but there is a second one, which the prediction overlooked.
# The writer ends with a ValueError. That looks like a mistake in the program, not like a conflict.
#   * failed: it ended with an error, and changed nothing.
RESENT["hung-writer"].refuted.update(
    dict.fromkeys(("any-snapshot", "lineage", "carried", "ledger"), "failed")
)
