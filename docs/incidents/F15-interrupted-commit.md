# F15: Interrupted lakehouse commit

**Mechanisms studied:** what a commit consists of, commits with an unknown outcome, notes outside of a commit,
the identity of an operation, files that nobody refers to

Part of the optional [lakehouse lab](../lakehouse.md).

## Context

A commit of Iceberg is not one step. PyIceberg writes data files, then a manifest that lists them, then a manifest list,
then a complete new version of the metadata. All of that is invisible. At last it asks the catalog to point to the new
version instead of the old one, and only this makes a snapshot current.

A writer that dies leaves its files behind, wherever it was. The one that starts after it has to find out whether the
operation took place. Three things look like an answer, and only the last one is:

| | What it shows |
|---|---|
| A Parquet file is in the storage | Somebody wrote it. It may never have been published |
| The writer has noted that it is done | It got as far as writing the note |
| The current snapshot, or one that it is built on, came from this operation | It took place |

## Hypotheses

Committed in `scenarios.py` before there was a writer (`2e5b8e1`), after reading the specification of Iceberg and the
source of PyIceberg 0.12:

1. Until the catalog confirms, readers see the state from before the operation, whatever is in the storage.
2. So repeating the operation is right at every point before that, and wrong after it.
3. A note outside of the commit is wrong on one side: written before it, it loses the operation, and written after it, it
   repeats the operation.
4. Looking for the rows in the storage is wrong as soon as there are files.
5. Looking for the rows in the table is right for an operation that adds rows, and wrong for one that changes them.
6. The name of the operation inside the snapshot is right everywhere, unless the operation needs two commits.
7. Nothing that a writer has left behind is cleaned up, and nothing that the table needs disappears.

## Injection

One writer does eight operations. At a known moment of the sixth one, the process kills itself with `SIGKILL`: no
handler runs, no file is closed. The moments are events of the library itself, seen by a FileIO and a catalog that
report what they are asked to do, and change nothing.

| Case | The process dies | Left behind, and referred to by nothing |
|---|---|---|
| `crash-planned` | Before it writes a file | Nothing |
| `crash-data-written` | When it is about to create the first manifest | 1 data file |
| `crash-manifests-written` | When it is about to create the manifest list | 1 data file, 1 manifest |
| `crash-metadata-written` | When it is about to ask the catalog | 1 data file, 1 manifest, 1 manifest list, 1 metadata file |
| `crash-swapping` | In the open transaction of the catalog, after its `UPDATE` | The same |
| `crash-committed` | Right after the catalog confirmed | Nothing. The snapshot is current |
| `reply-lost` | It does not. PostgreSQL commits, and the connection breaks before the answer arrives | Nothing. The snapshot is current |
| `crash-committed-change` | As in `crash-committed`, in an operation that pays and reprices orders | Nothing, or half of the operation |

The last column is not a description, but a check. After each crash, the lab compares the storage and the pointer in the
catalog with this table. If they do not agree, the run counts as failed and not as a result.

For `reply-lost`, a small proxy stands between the writer and PostgreSQL. It passes the `COMMIT` on, waits until
PostgreSQL has confirmed it, and closes both connections. The writer gets an error for a commit that took place.

Then the same writer is started again, with the same eight operations.

## Strategies

All plan with the same code and write through the same library. They differ in how a new process learns what is done:

| | Before it repeats an operation, it asks |
|---|---|
| `mark-first` | A file with notes, written before the commit |
| `mark-after` | A file with notes, written after the commit |
| `inspect-files` | The same, and if in doubt, whether the rows are in the files of the storage |
| `inspect-table` | The same, and if in doubt, whether the rows are in the table |
| `operation-id` | The table: is there a snapshot with the name of this operation, among those that lead to the current one? |
| `conditional` | The same. It differs in [F16](F16-concurrent-writers.md) |
| `split-commit` | The same, but it deletes old rows in one commit and adds new ones in a second one |

The name is a property in the summary of the snapshot, so the catalog publishes it together with the rows, or not at all.

## Reproduce

```bash
uv run --extra lakehouse failure-lab lakehouse compare interrupted-commit
uv run --extra lakehouse failure-lab lakehouse compare interrupted-commit --case crash-swapping --catalog sqlite
```

## Results

Seed 42, 12 orders: 49 runs. **All second attempts reported success, and 15 of them left a wrong table.**

| | Before a file | Files, no confirmation (4 cases) | Confirmed, or reply lost | A change, confirmed |
|---|---|---|---|---|
| `mark-first` | **6 orders lost** | **6 orders lost** | right | right |
| `mark-after` | right | right | **6 orders twice** | **changes twice, +7.50** |
| `inspect-files` | right | **6 orders lost** | right | **changes twice, +7.50** |
| `inspect-table` | right | right | right | **changes twice, +7.50** |
| `operation-id` | right | right | right | right |
| `conditional` | right | right | right | right |
| `split-commit` | | | | **12 orders gone, -2,227.03** |

The lost and the doubled orders are worth 1,051.83 of revenue each time. All hypotheses held.

- **Two moments that look the same are not.** `crash-metadata-written` and `crash-committed` have the same files in the
  storage. One line in the catalog is the difference, and it decides whether repeating is right or wrong.
- **A file is not a commit.** `inspect-files` found all of its rows, in a complete Parquet file that no snapshot refers
  to, and noted the operation as done.
- **A table that has the rows is not a proof either.** After the changes, the payments were in the table as planned, but
  planning again gave prices one step higher, which nobody had written yet. So they were raised twice.
- **An error is not a "no".** In `reply-lost`, the writer got an exception from a commit that readers could already see.
- **The name of an operation says that something was committed under it.** `split-commit` died between its two commits. Its
  successor found the name on the first one, the delete, and took the operation for done. The identity is only as good
  as the commit is whole. PyIceberg can do both in one: `overwrite`, which the other strategies use.

### Unknown commits

| The writer has | The commit is | How it is found out |
|---|---|---|
| The confirmation of the catalog | Confirmed | – |
| A refusal (`CommitFailedException`) | Not there | – |
| Any other error, or no answer | **Unknown** | Only by asking the table |
| Died | **Unknown** | Only by asking the table |

PyIceberg 0.12 makes the same distinction for its files: after a refusal it deletes the manifests of the attempt, and
after any other error it deletes nothing, because they may be in use.

## Learnings

- **Persist the identity with the effect.** This is what [F04](F04-partial-write.md) and [F07](F07-offset-commit.md) found
  for a checkpoint and for an offset. A table format has a place for it: the summary of the snapshot.
- **Ask for ancestors of the current snapshot, not for any snapshot.** After a rollback, the snapshot is still in the
  metadata, and its rows are not in the table. A test shows it.
- **"Files left behind" is normal.** No strategy avoids them. They cost space, and do no harm as long as nobody takes the
  directory for the table. Whether they may be deleted is another question, of [F19](../roadmap.md).

## Limitations

- **Not exactly-once.** The effect in this one table appears once, as long as the operation keeps its name and the snapshot
  is kept. **After snapshots are expired, their operations are forgotten**, and would be done again. A test shows this too.
- One writer at a time. With two of them, `operation-id` is not enough: see [`zombie-writer`](F16-concurrent-writers.md).
- `SIGKILL` ends a process, not a machine. PyIceberg does not ask the operating system to write its files to the disk
  (`fsync`), so after a loss of power the catalog could point to files that are not there. This was not tested.
- A local directory stands for the storage. Requests to an object store that fail or are answered late were not tested.
