# F18: Schema and partition evolution

**Mechanisms studied:** columns by number and by name, changes that no commit notices, repeated commits after a change
of the partitions, changes of meaning

Part of the optional [lakehouse lab](../lakehouse.md).

## Context

In [F05](F05-schema-drift.md) a producer changed its files, and a contract at the entrance decided what to do with them.
A table of Iceberg has no entrance. Its owner changes the columns or the partitions of the table itself, in one commit,
without rewriting a file. The applications that were built for the first schema go on writing, and nobody asks them.

The format promises a lot for this. A column is a **number**, and its name is only a label of today. A file keeps the
numbers that it was written with, so it can be read after any change that is allowed. The questions are: who goes by the
numbers, who notices that something has changed, and does a value still mean what its column says?

| Family | Question | Trials |
|---|---|---:|
| `changed` | What does PyIceberg 0.12 let the owner change, and does the table work afterwards? | 24 |
| `read` | Files from before and after a change, and one question. Which readers get the right answer? | 24 |
| `written` | An application that was built for the first schema goes on. What comes of it? | 44 |
| `partitioned` | The same for partitions | 16 |
| `later` | Going back, expiring and cleaning, in a table with several schemas and partitions | 6 |

## Hypotheses

Committed in [`evolution.py`](../../src/failure_lab/lakehouse/evolution.py) before there was any code for them
(`cab75ef`), with an expected result for each trial. They rest on the specification of format 2 and on the source of
PyIceberg 0.12.0:

1. Who goes by numbers reads and writes the right columns, whatever they are called. Who goes by names is right until a
   name is used again.
2. No commit notices a change of the schema or of the partitions, because such a change creates no snapshot. Whoever
   needs to know has to ask for the schema in the commit.
3. A commit that the library repeats by itself, with files that are ready, is wrong if the partitions have changed.
4. A change of the meaning gets past everything, except a version number of the meaning that the owner raises, and that
   the writer looks at.
5. Going back, expiring and cleaning work as they do without such changes.

Before the first run, they were changed twice. Three trials spoke of partitions by month, and writing into those turned
out to need a package that this lab does not have (`77db329`). Three more were added when reading the source had shown
that the partition of a row is found **by the name** of its column (`43a7b37`). After a test had shown a table that can
only grow, one trial was added [without a hypothesis](#a-table-that-can-only-grow). It counts as an observation.

## Strategies

Four ways to write, for an application that was built for the first schema. All of them look at the table again after a
refused commit, like `conditional` in [F16](F16-concurrent-writers.md).

| | Hands over | Before it writes | Its commit requires |
|---|---|---|---|
| `by-name` | Columns with names, as most programs with Arrow do | – | The snapshot |
| `by-id` | The numbers of the columns, as in F15 to F19 | – | The snapshot |
| `pinned` | The same | The table must have the schema that it was built for | The snapshot and the schema |
| `contract` | The same, and keeps columns that it does not know | Its own columns must be there, and the version of the meaning must be the one that it knows | The snapshot and the schema that it has looked at |

PyIceberg has no public way to require a schema in a commit. The lab adds that requirement to the transaction through a
[private method](../../src/failure_lab/lakehouse/writer.py). The specification has the requirement, and catalogs check
it.

## Reproduce

```bash
uv run --extra lakehouse failure-lab lakehouse trial F18                                       # 114 trials
uv run --extra lakehouse failure-lab lakehouse trial F18 --catalog sqlite                      # without Docker
uv run --extra lakehouse failure-lab lakehouse trial written --case name-reused-optional
uv run failure-lab report                                                                      # and look at them
```

## Results

113 of 114 had a hypothesis, and 107 of these held. PostgreSQL and SQLite gave the same outcome in every trial.

### What the owner can change

| | |
|---|---|
| Accepted, and the table works | A new column that may be empty, another name, another order, a column less, the same name for a new column, an optional column instead of a required one, wider integers, wider floating point numbers, more digits, back to earlier partitions |
| Refused | A required column without a value for old rows, a name that is taken, removing the key, removing the column of the current partitions, a required column instead of an optional one, narrower integers, another type, two partitions by time from one date |
| Beyond the specification of format 2 | A required column with a default value, text that becomes bytes. PyIceberg can live with both. The second reader of this lab refuses the first and disagrees about the second |
| **Broken** | Fewer decimals, partitions by month and by day without `pyiceberg-core`, and [removing the column of earlier partitions](#a-table-that-can-only-grow) |

- **`decimal(10, 4)` can become `decimal(10, 2)`, and then nobody can read the table.** The specification does not allow
  it. PyIceberg changes the schema without a word, and every scan ends with `Rescaling Decimal value would cause data
  loss`.
- **The one who breaks the table does not notice.** Partitions by month are accepted by a PyIceberg that cannot write
  them. The next writer gets the error.

### Who reads what

| | by position | by name | by directory | by number | PyIceberg |
|---|---|---|---|---|---|
| A column was added | right | right | – | right | right |
| A column got another name | right | **wrong** | – | right | right |
| Two columns changed places | **wrong** | right | – | right | right |
| A name was used again for something else | **wrong** | **wrong** | – | right | right |
| An integer became a long | right | right | – | right | right |
| The partitions changed twice | – | right | **wrong** | right | right |

`by name` is DuckDB with the list of files of the snapshot and the names of today. After a new name, it returned `NULL`
for the amount of each of the 10 older rows, without an error. `by directory` looks for the files of a day where the
directories say that they are. It found 7,094 of 65,421, because most files are from before there were partitions by
day.

### An old application goes on

| The owner | `by-name` | `by-id` | `pinned` | `contract` |
|---|---|---|---|---|
| adds a column | right | right | rejected | right |
| adds a column and fills it. Then orders change | **wrong** | **wrong** | rejected | right |
| renames a column | failed | right | rejected | right |
| renames a column, and gives its name to a new one | failed ¹ | right | rejected | right |
| the same, and the renamed column may be empty | **wrong** | right | rejected | right |
| removes a column that the application writes | failed | right | rejected | rejected |
| says that amounts include shipping from now on | **wrong** | **wrong** | **wrong** | rejected |

¹ Expected to be wrong. The renamed column must not be empty, and this writer no longer fills it. So the constraint
protected the table, and not the writer. The next row is the same without the constraint.

And if the change takes place while the application is at work, between its look at the table and its commit:

| The owner | `by-name` | `by-id` | `pinned` | `contract` |
|---|---|---|---|---|
| renames, and uses the name again | right | right | rejected | right |
| the same, and somebody else commits, so that it has to plan again | failed ¹ | right | rejected | right |
| raises the version of the meaning | **wrong** | **wrong** | **wrong** | **wrong** |
| the same, together with an empty snapshot | **wrong** | **wrong** | **wrong** | rejected |

- **Copy-on-write erases what the application does not know.** To change an order, it reads the whole row and writes it
  back. The 12 rows of the files that it touched lost their value in the new column. It reported success. This needs
  no concurrency, no crash, and no change that anybody would call incompatible.
- **Planning again was the cure in F16, and is what does the damage here.** The first attempt of `by-name` had matched
  its columns before the change, and was right. The second one matches them with new names.
- **Every type is right, every commit was accepted, and the numbers mean something else.** With `name-reused-optional`,
  the amounts of six orders went into a column that means another amount. No check of names, types, counts or
  constraints finds this.
- **Nothing can require a property of the table in a commit.** `contract` looks at the version of the meaning, and is
  still wrong if the owner raises it a moment later. An owner who adds an empty snapshot in the same commit makes every
  commit fail that has begun before. That is the fence of
  [F19](F19-orphan-files-expiration.md#why-the-fence-holds-and-when-it-does-not), for another purpose.

### The partitions change

| | `operation-id` | `conditional` | `contract` |
|---|---|---|---|
| Before the writer goes on | right | right | – |
| Between its look and its commit | right | right | – |
| A new column becomes the partition while its files are ready | **wrong** | failed ² | right |
| A table without partitions gets some while its files are ready | failed | right | right |
| The column of the partition gets another name | failed | failed | right |
| That column and another one exchange their names | **wrong** | **wrong** | right |

² Expected to be right. It plans again, and cannot write to partitions of a column that it does not hand over. Nothing
is changed.

- **The library repeats a refused commit with the same files, and lists them under the new partitions.** It took the
  status of the six orders, `paid`, for their value in the new column, because it was the value of the partition when
  the files were made. The files do not have that column, so readers believe the list. The orders now say that they came
  from the channel `paid`.
- **The values of a column are found by its number, and those of its partition by its name.** After the two names were
  exchanged, each value was in the right column, and each file in the wrong partition. A look at all rows is right. A
  question for one status leaves out files and gives 16 rows of 19, and 6 of 9.
- **Changing partitions rewrites nothing.** Old files keep their old partitions, and scans were right with several specs
  in one snapshot.

### A table that can only grow

While the partitions are in use, PyIceberg refuses to remove their column. After the partitions were replaced, it allows
it. Reading and adding rows work. But no row in an old file can be changed or removed any more: rewriting its list of
files ends with a `TypeError`, because the type of the old partition is no longer known, and `inspect.files()` fails
too. The first version of these trials only added rows, and would have called this accepted. This one was found by a
test, and is no confirmed prediction.

### Later

A table whose columns and partitions had changed went back, expired its snapshots and was cleaned, with
[`carried` and `decided`](F19-orphan-files-expiration.md#what-is-forgotten). All six trials were right:

- **Going back to a snapshot does not bring back its schema or its partitions.** The table shows the old rows with the
  columns of today. A look at the same snapshot by its number shows the columns that it had then.
- **Expiring removes no schema and no partition spec.** Old files still need them.
- An operation that was done under the first schema was recognized under the last one.

## Compared with F05

| | F05, files that arrive | F18, a table that is shared |
|---|---|---|
| Who changes | The producer of the data | The owner of the table. The producers are the ones who do not know |
| Where a contract can be checked | At the entrance, before loading | Nowhere by itself. Only in each writer, and in the requirements of its commit |
| A new column | Harmless | Harmless to add. [Erased](#an-old-application-goes-on) by whoever writes whole rows |
| Another name | Stops loudly, 1 delivery behind | Harmless by number, stops by name, **wrong** if the name is used again |
| Another type | Became a wrong number | Refused, except for [two ways](#what-the-owner-can-change) that the specification does not allow |
| Another meaning, announced | Stopped by the version number of the schema | Stopped by a version number, **if the writer sees it in time** |
| Another meaning, and nobody says so | Gets past everything | Gets past everything |

Iceberg settles by itself what F05 needed a contract for: which bytes belong to which column. It settles nothing about
what the values mean. In both labs, a version number that somebody raises on purpose was the only thing that stopped a
change of meaning. Here it has to be tied to a snapshot as well, or a writer that is under way misses it.

## What was refuted

| Expected | Found |
|---|---|
| Removing the column of the current partitions breaks the table | Refused, by the check of the new metadata |
| Partitions by month, and then by day, are accepted | Accepted, and then nobody can write without another package. Two hypotheses |
| `by-name` is wrong after a name was used again | It fails, if the old column must not be empty. Two hypotheses, before and during a commit |
| `conditional` is right after the partitions were refined | It fails, and changes nothing |

Also found on the way: the [second reader](../lakehouse.md#a-second-reader-of-the-metadata) had accepted a table with
fewer decimals, because DuckDB rounds 1.2345 to 1.23 without a word. It compares types since then.

## Learnings

- **Hand over the numbers of the columns.** Everything that went by name was wrong or failed in some trial, also inside
  the library.
- **Require the schema in the commit.** Otherwise nothing tells a writer that the table is no longer the one that it was
  built for.
- **Being strict costs availability.** `pinned` was only wrong about the meaning, and rejected harmless changes too.
  `contract` is right more often, but has more rules that can be wrong.
- **Let the library not repeat commits by itself** if the partitions of a table can change. `commit.retry.num-retries` =
  0.
- **Give the meaning of values a version, and raise it together with a snapshot.**
- **Do not remove a column that earlier partitions were made from** while files with those partitions are there.

## Limitations

- PyIceberg 0.12.0 and format 2. Format 3 has default values, and other engines match columns in other ways.
- Without `pyiceberg-core`, no partition by month, day, bucket or truncated value was written. Partitions were made from
  whole columns.
- No nested columns, no delete files, no branch, one table. Moving a column into another one was not tried.
- The meaning is a number that an owner raises. Whether anybody does so is not a question for a laboratory.
- `contract` uses a private method of the library, which can change with any version.
