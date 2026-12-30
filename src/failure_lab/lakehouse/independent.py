"""A second reading of the metadata of Iceberg, without PyIceberg. Hypotheses first.

Until now, PyIceberg wrote the tables, said which files belong to them, and was judged by that. A
mistake that it makes twice would have gone unnoticed.

Three ways were compared before anything was written:

* the extension ``iceberg`` of DuckDB. It is not part of the package, and would be loaded as a
  binary from the network when it is first used, outside of what ``uv.lock`` pins. It answers
  queries, and says neither what is missing nor what nobody refers to,
* ``fastavro`` for the manifests, a new dependency for two small kinds of files,
* reading them directly. The specification is public, the metadata is JSON, and an Avro file brings
  its own schema. The few types that manifests use fit on one page.

The last one was chosen. DuckDB, which is there already, reads the rows by the numbers of the
columns.

It supports what this lab writes, and refuses everything else, because an answer that ignores what
it does not understand looks like an answer: format 2, data files in Parquet, copy-on-write, flat
columns, the main branch, and partitions by a column as it is, by year, month or day.
"""

# What is done to a table, or to one of the two readings, and where the comparison must show it.
# Hypotheses, like everything else: none of this existed when they were written.
TAMPERED = {
    "another-current-snapshot": "current",
    "another-parent": "snapshots",
    "a-manifest-forgotten": "manifests",
    "a-file-forgotten": "files",
    "a-file-too-many": "files",
    "another-schema": "schema",
    "another-spec": "spec",
    "a-value-changed": "rows",  # in a data file, with the same number of rows
    "a-file-deleted": "missing",
    "a-file-nobody-knows": "unreferenced",
    "a-partition-that-does-not-match": "partitions",
}
# About every table of F15 to F19 and of the contract of memory:
#   * Both readings agree on the current snapshot, the ancestors, the manifests, the files, the
#     schema and partition spec of each, and on the rows of every snapshot whose files are there.
#   * Where an experiment has deleted files that somebody needed, both miss the same ones.
