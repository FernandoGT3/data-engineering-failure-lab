"""F18: hypotheses about tables whose columns and partitions change while they are in use.

Written before any of its code existed. They rest on the specification of Iceberg, format 2, and on
the source of PyIceberg 0.12.0, which was read for this purpose. So most of them check whether a
mechanism has the consequences that it seems to have. None of them had been tried.

What was found in the source, and what most of this follows from:

* A column is its number. Files have the number of each column, and readers look for that. An Arrow
  table that a writer hands over has numbers only if somebody put them there. Without them,
  PyIceberg takes the names, and the names of the moment.
* A change of the schema or of the partitions creates no snapshot. The commit of a writer only
  requires that the snapshot is the one that it knows. So it does not notice such a change.
* If PyIceberg repeats a refused commit by itself, it keeps the data files. It lists them under the
  partitions that the table has by then, and not under those that they were made for.
* An application only writes the columns that it knows. Copy-on-write writes whole rows.

``CHANGED``: What does PyIceberg let you change, and what does the table look like afterwards?
``READ``: Files from before and after a change, and one question. Who gets the right answer?
``WRITTEN``: An application that was built for the first schema goes on writing. What comes of it?
``PARTITIONED``: The same for partitions.
``LATER``: Going back, expiring and cleaning, in a table with several schemas and partitions.

Three trials were **restated before their first run**: ``partitions-changed`` of READ, and
``refined-and-repeated`` and the question about one day of PARTITIONED. They spoke of months that
become days. When the partitions of another experiment were first used, PyIceberg refused to write
into partitions by month: that takes the package ``pyiceberg-core``, which this lab does not have.
So partitions are made from whole columns here. The first version is in commit cab75ef.

Three trials were **added before the first run** of F18, when its code was being written:
``name-reused-optional``, ``partition-renamed`` and ``names-exchanged``. The source says that the
values of a column are found by its number, but those of its partition by its name. And a column
that must not be empty might protect a table from a writer that uses names.
"""

from dataclasses import replace

from failure_lab.lakehouse.trials import table

# --- what can be changed --------------------------------------------------------------------------
#
#   * accepted: the specification allows it, old rows are what they were, and new ones can be added,
#   * refused: PyIceberg says no, and nothing has changed,
#   * beyond: the specification of format 2 does not allow it. PyIceberg does it, and can live with
#     it,
#   * broken: PyIceberg does it, and afterwards cannot read the table or not write to it,
#   * wrong: PyIceberg does it, and old rows say something else than before.
CHANGED = table(
    ("pyiceberg",),
    add_optional=("A new column that may be empty", "accepted"),
    add_required=("A new column that must not be empty", "refused"),
    # Format 2 has no default values. Nothing in UpdateSchema asks for the format.
    add_required_with_default=("The same, with a value for the old rows", "beyond"),
    rename=("Another name", "accepted"),
    rename_to_taken=("The name of another column", "refused"),
    reorder=("Another order", "accepted"),
    remove=("A column less", "accepted"),
    remove_and_add_again=("A column less, and later one with the same name", "accepted"),
    remove_key=("The column that identifies the rows", "refused"),
    # Only the names of partitions are compared with those of the columns.
    remove_partition_source=("The column that the partitions are made from", "broken"),
    to_optional=("What had to be there may be missing", "accepted"),
    to_required=("What could be missing has to be there", "refused"),
    int_to_long=("A wider integer", "accepted"),
    float_to_double=("A wider floating point number", "accepted"),
    more_digits=("decimal(10, 2) becomes decimal(12, 2)", "accepted"),
    long_to_int=("A narrower integer", "refused"),
    long_to_string=("Another type", "refused"),
    # ``promote`` compares the scale of the old type with itself.
    fewer_decimals=("decimal(10, 4) becomes decimal(10, 2)", "broken"),
    string_to_binary=("Text becomes bytes", "beyond"),
    partition_by_month=("Partitions for a table that had none", "accepted"),
    month_to_day=("Finer partitions", "accepted"),
    partition_as_before=("Back to the first partitions, which get their old number", "accepted"),
    month_and_day_at_once=("Two partitions made from one date", "refused"),
)

# --- who reads what -------------------------------------------------------------------------------
#
#   * right: the rows, under the columns that they were written for,
#   * failed: the reader ended with an error, and gave no answer,
#   * wrong: it gave an answer that is not true.
READERS = {
    "by-position": "The first column of a file is the first column of the table",
    "by-name": "DuckDB, with the names that the table has today, from all files of the snapshot",
    "by-directory": "Finds the files of a day by the names of the directories",
    "by-id": "The independent reader: the numbers in the files, from the metadata alone",
    "pyiceberg": "A scan of PyIceberg",
}
READ = table(
    tuple(READERS),
    column_added=("A column was added", "right right - right right"),
    renamed=("A column got another name", "right wrong - right right"),
    # Two columns of the same type changed places, so nothing fails.
    reordered=("Two columns changed places", "wrong right - right right"),
    name_reused=(
        "A column was removed, and later one was added that has its name and means something else",
        "wrong wrong - right right",
    ),
    widened=("An integer became a long", "right right - right right"),
    # What is the revenue of one day? First there were no partitions, then one for each status, then
    # one for each day.
    partitions_changed=("The partitions changed twice", "- right wrong right right"),
)

# --- an old application goes on -------------------------------------------------------------------
#
#   * right: the table is what the business meant, each value under the column that it belongs to,
#   * rejected: the writer said that it cannot do this, and the table is right without it,
#   * failed: it ended with an error that it did not expect, and changed nothing,
#   * wrong: it reported success, and the table says something else than what was meant.
#
# All of them plan again after a refused commit, like ``conditional``.
WRITERS = {
    "by-name": "Hands over columns with names, as most programs with Arrow do",
    "by-id": "Hands over the numbers that the columns had when it was built, as in F15 to F19",
    "pinned": "Like by-id, but only while the schema is the one that it was built for. The commit "
    "requires that as well",
    "contract": "Like by-id. Keeps the columns that it does not know, refuses if one of its own is "
    "gone or if the owner has raised the version of the meaning, and requires its schema in the "
    "commit",
}
WRITTEN = table(
    tuple(WRITERS),
    column_added=("The owner adds a column. Then it adds orders", "right right rejected right"),
    # It reads whole rows, and writes back what it knows of them.
    column_added_then_change=(
        "The owner adds a column and fills it. Then it changes orders",
        "wrong wrong rejected right",
    ),
    renamed=("The owner renames a column", "failed right rejected right"),
    # amount_cents becomes net_cents, and a new amount_cents means the amount with tax.
    name_reused=(
        "The owner renames a column, and gives its name to a new one",
        "wrong right rejected right",
    ),
    name_reused_optional=(
        "The same, and the column that lost its name may be empty",
        "wrong right rejected right",
    ),
    # PyIceberg leaves out a column whose number the table does not have, and says nothing.
    removed=("The owner removes a column that it writes", "failed right rejected rejected"),
    # Like changed-meaning in F05: names, types and numbers stay. The owner raises a number of its
    # own in the properties of the table.
    meaning_changed=(
        "The owner declares that amounts include shipping from now on",
        "wrong wrong wrong rejected",
    ),
    # It looked before the change, and writes after it. Its files have the old numbers.
    name_reused_under_way=(
        "The same as name-reused, between its look at the table and its commit",
        "right right rejected right",
    ),
    # Planning again was the cure in F16. Here it is what does the damage.
    name_reused_and_refused=(
        "The same, and somebody else commits, so that it has to look again",
        "wrong right rejected right",
    ),
    # No commit can require a property of the table.
    meaning_changed_under_way=(
        "The same as meaning-changed, between its look and its commit",
        "wrong wrong wrong wrong",
    ),
    meaning_changed_with_a_fence=(
        "The same, and the owner adds an empty snapshot in the same commit",
        "wrong wrong wrong rejected",
    ),
)

# --- partitions change ----------------------------------------------------------------------------
#
# The outcomes are the same. The table is only right if questions about one partition, which
# PyIceberg answers with the help of the partitions, get the same answers as a look at all rows, and
# if a look at all rows shows what was written.
PARTITIONED = table(
    ("operation-id", "conditional", "contract"),
    changed_before=("The table gets partitions. Then the writer goes on", "right right -"),
    changed_under_way=("The same, between its look and its commit", "right right -"),
    # The catalog refuses. PyIceberg repeats with the same files, and takes their status for the
    # value of the new column. The files do not have that column, so readers believe it.
    refined_and_repeated=(
        "A column is added, and replaces the status as the partition, while the files of the "
        "writer are ready",
        "wrong right right",
    ),
    # Files without a partition do not fit into a list with one.
    introduced_and_repeated=(
        "A table without partitions gets some while the files of the writer are ready",
        "failed right right",
    ),
    # The writer hands over the numbers of the columns, and the names that they had once.
    partition_renamed=(
        "The column that the partitions are made from gets another name. Then the writer goes on",
        "failed failed right",
    ),
    # Nothing is missing, so nothing fails. The files get the values of the other column.
    names_exchanged=(
        "That column and another one exchange their names. Then the writer goes on",
        "wrong wrong right",
    ),
)

# --- later ----------------------------------------------------------------------------------------
#
# After operation 5 a column is renamed, one is added, and the table gets partitions. Operations 6
# to 8 follow, by an application that was built for the first schema and hands over numbers. In the
# end, everything is sent again.
LATER = table(
    ("carried", "decided"),
    went_back=("Back to before the change, with the decision to do 6 to 8 again", "right right"),
    expired=("All but the current snapshot are expired", "right right"),
    cleaned=(
        "The same, and a fenced maintenance deletes what is left of a killed writer",
        "right right",
    ),
)
# About all of them:
#   * Going back to a snapshot does not bring back its schema or its partitions. The table keeps the
#     current ones, and shows the old rows with them.
#   * A look at an old snapshot shows the columns that the table had then, and the same snapshot as
#     the current one shows those of today.
#   * Expiring snapshots removes no schema and no partition spec from the metadata.
#   * The independent reader agrees with PyIceberg about every table of F18 except after
#     ``refined-and-repeated``. There it finds a partition that does not match the rows of its file.
#   * An operation that was done under an old schema is recognised under the new one, whatever
#     changed.

# --- found out since then -------------------------------------------------------------------------
#
# The hypotheses above stay as they were. What happens instead:

# The check of the metadata finds the partition without its column. Only ``update_schema`` did not.
CHANGED["remove-partition-source"].refuted["pyiceberg"] = "refused"
# The change itself is accepted. The next writer learns that a package is missing.
CHANGED["partition-by-month"].refuted["pyiceberg"] = "broken"
CHANGED["month-to-day"].refuted["pyiceberg"] = "broken"
# The old column must not be empty, and this writer does not fill it. So nothing is written. If it
# may be empty (``name-reused-optional``), the hypothesis is right.
WRITTEN["name-reused"].refuted["by-name"] = "failed"
WRITTEN["name-reused-and-refused"].refuted["by-name"] = "failed"
# It plans again, and cannot write to a table with partitions made from a column that it does not
# hand over. Nothing is changed.
PARTITIONED["refined-and-repeated"].refuted["conditional"] = "failed"

# Added when a test had shown it, so this one is no prediction. The column of a partition that is no
# longer in use can be removed. The rows can be read, and more can be added. But no old row can be
# changed or removed any more, because PyIceberg cannot write down the old partition of its file.
# The first version of these trials only added rows, and would have called this accepted.
CHANGED |= table(
    ("pyiceberg",),
    remove_old_partition_source=(
        "The column that the partitions were made from, which are no longer in use",
        "broken",
    ),
)
CHANGED["remove-old-partition-source"] = replace(
    CHANGED["remove-old-partition-source"], predicted=False
)

#   * After this, the cells of ``contract`` in the first two trials about repeated commits were
#     added, with their hypotheses, before they were run.
#   * ``names-exchanged`` did not come to its question at first. If the partition has the name of
#     its column, as ``add_identity`` gives it, PyIceberg refuses to let another column have that
#     name. So the partition of this trial has a name of its own.
#   * The note about the independent reader was not complete. It also disagrees after
#     ``names-exchanged``, where the partitions are wrong as well, and about the two changes that go
#     beyond the specification: it refuses the table with default values, and text as bytes.
#   * ``fewer-decimals`` found a mistake in that reader. DuckDB rounded 1.2345 to 1.23 without a
#     word, where PyIceberg gave up. Since then it compares the types in the files with those of the
#     table.
