# F19: Orphan files and snapshot expiration

**Mechanisms studied:** when a file that nobody refers to may be deleted, writers that are late, fences, the order of
the steps of a maintenance, what a table forgets together with a snapshot

Part of the optional [lakehouse lab](../lakehouse.md).

## Context

A table that is never cleaned up only grows. [F15](F15-interrupted-commit.md) and [F16](F16-concurrent-writers.md) left
files behind that no snapshot refers to, and every change leaves files that only the past needs. Two procedures help,
and both destroy something:

| | Removes | What else goes |
|---|---|---|
| Expiring snapshots | Snapshots from the metadata | Time travel to them, and what they say about operations |
| Deleting orphans | Files that nobody refers to | Whatever somebody was about to refer to |

"Nobody refers to it" is a statement about now. A writer [first writes its files and then publishes
them](F15-interrupted-commit.md#context), so the files of a healthy commit look like garbage until its last step.

### What PyIceberg 0.12 does, and what this lab does

- **PyIceberg expires snapshots, in the metadata.** `table.maintenance.expire_snapshots()` deletes no file. After
  expiring all snapshots but one, [the directory was as large as before](../../tests/test_lakehouse_recovery.py).
- **PyIceberg has no procedure for orphan files.** What deletes files here is [code of this
  lab](../../src/failure_lab/lakehouse/maintenance.py). Its results say something about ideas, and nothing about
  `remove_orphan_files` of Spark or about other engines.

Snapshots are always expired by PyIceberg. Files are only deleted inside a warehouse that the experiment has just made
and marked as disposable, never through a link, and never if one of the files is not what it should be. Before each
deletion, the maintenance writes an inventory: each file with its path, its size, its hash, its age, who needs it, and
what is about to happen to it. A dry run stops there, and [changes nothing](#what-the-maintenance-says).

## Hypotheses

Committed in [`cleaning.py`](../../src/failure_lab/lakehouse/cleaning.py) before there was any code for them
(`68aa4b5`), with an expected result for each of 56 combinations:

1. Deleting what no snapshot refers to is right after a crash, and wrong while a writer is at work.
2. A window of time moves this problem to writers that are slower than the window. It does not solve it.
3. The writers' own reports are wrong about exactly those commits whose result was never heard.
4. An empty snapshot, published after the files were listed, makes every older attempt impossible, if nobody repeats
   refused commits with the same files.
5. Nothing of this protects a reader, because a reader does not commit.
6. After an expiry, a writer that looks for its operations in the snapshots does them again.

## Strategies

| | Deletes |
|---|---|
| `current-only` | Everything that the current snapshot does not need |
| `unreferenced` | Everything that no snapshot in the metadata needs |
| `older-than` | The same, if it is older than a window. Here 1.5 seconds, in reality days |
| `by-report` | Files of attempts that reported a failure, or that were silent for the window |
| `leases` | Like `unreferenced`, if no writer and no reader is registered as active. Otherwise nothing |
| `fenced` | Lists the files, publishes an empty snapshot, and deletes what is on the list and still not needed |
| `delete-first` | Like `unreferenced`, but deletes the files before it expires their snapshots |

## Reproduce

```bash
uv run --extra lakehouse failure-lab lakehouse trial F19
uv run --extra lakehouse failure-lab lakehouse trial cleaned --case late-writer
uv run --extra lakehouse failure-lab lakehouse trial forgotten --catalog sqlite      # without Docker
```

## Results

### Which files may go

| | `current-only` | `unreferenced` | `older-than` | `by-report` | `leases` | `fenced` |
|---|---|---|---|---|---|---|
| A writer was killed. Another one has done its work since | **wrong** | right | right | right | deferred | right |
| A writer is about to commit | **wrong** | **wrong** | right | right | deferred | right |
| The same, but it hangs for longer than the window | **wrong** | **wrong** | **wrong** | **wrong** | deferred | right |
| The same, and PyIceberg repeats its commits by itself | **wrong** | **wrong** | **wrong** | **wrong** | deferred | deferred |
| A writer was killed after its commit, before it could say so | **wrong** | right | right | **wrong** | deferred | right |
| A reader is at work on a snapshot that is then expired | **wrong** | **wrong** | **wrong** | right | deferred | deferred |

*Deferred* means that the strategy said why it cannot show that it is safe, and deleted nothing. *Wrong* means that
something is gone that a snapshot, a reader or a commit needed.

- **The writer whose files were deleted was told that it had succeeded.** Iceberg does not look whether the files of a
  commit are there. The catalog accepted the commit, and from that moment **the table could not be opened at all**, by
  anybody, because its newest metadata file was one of those that had been deleted. If only the data file is gone, the
  table opens, and the first report fails.
- **A window is a guess about the slowest writer.** `older-than` was right until a writer was slower. No length changes
  that. A longer one makes it rarer, and more surprising. It is a good second condition, and no proof.
- **The reports of the writers are silent about what matters most.** `by-report` deleted the files of a commit that had
  taken place, because the writer died before it could say so.
- **`leases` is safe, and stops working at the first crash.** The registration of a dead writer stays. Nobody can
  tell it from a slow one, so somebody has to remove it, and that person guesses. Four files were left behind here.

### Why the fence holds, and when it does not

A commit can only replace the snapshot that it was planned on. So a new snapshot, even an empty one, makes all commits
impossible that have begun before it. The order matters:

1. List the files.
2. Publish the empty snapshot.
3. Read what is needed now. Whoever was faster than the fence is in there.
4. Delete what is on the list and not needed.

A file on the list belongs to an attempt from before the fence. Either it has succeeded, and step 3 finds the file, or
it will never succeed. This needs no clock. Each part of it is needed, and
[tests](../../tests/test_lakehouse_recovery.py) remove one at a time:

| Without | What happens |
|---|---|
| A snapshot, only a change of a property | Nobody compares it. The late writer commits, and its files are gone |
| `commit.retry.num-retries` = 0 | The library repeats the refused commit on top of the fence, **with the same data files**. This is the default |
| Listing before the fence | The files of a writer that began after the fence are deleted |
| Asking who reads | A long query loses its files. It gets an error, not a wrong answer |

The strategy checks the second one itself, and defers. It is a property of the table that writers can ignore, so this is
an agreement between all writers, and not a lock. The same is true for a writer that writes its files first and loads
the table afterwards: the fence does not hold it.

### The first run was wrong

`fenced` was meant to be right when the maintenance is killed between its two steps and started again. In the first run
it was wrong, and no file was missing. **The maintenance had made the table forget its operations.** The writer used
`carried`, where each snapshot repeats how far the producer has come. The fence did not repeat it. The second
maintenance expired everything but the newest snapshot, which was the fence, and the producer did all of its work again.

Now the fence carries the mark on, and the result is right. The lesson is larger than the repair: **whoever adds a
snapshot takes part in the memory of the table**, also a compaction, or a colleague with a script. `carried` survives an
expiry only if all of them know that. A property of the table does not have this problem.

This is now a [contract](../lakehouse.md#the-memory-of-a-table), and there are strategies that notice when somebody has
broken it.

### The order of the two steps

| The maintenance is killed between them, and started again | |
|---|---|
| Expire, then delete | right. Files are left behind, and the next run finds them |
| Delete, then expire | **wrong** in between: the metadata offers snapshots that cannot be read. The next run repairs that |

### What is forgotten

All snapshots but the current one are expired. Then the producer sends all operations again, with the
[memories of F17](F17-rollback-time-travel.md#strategies):

| | `any-snapshot` | `lineage` | `carried` | `ledger` | `decided` |
|---|---|---|---|---|---|
| Expired | **wrong** | **wrong** | right | right | right |
| Expired by somebody who does not know of `decided` | **wrong** | **wrong** | right | right | undecided |
| 6 to 8 were withdrawn before | **wrong** | **wrong** | **wrong** | right | right |

- **The strategy that was right in all of F15 and F16 did 22 orders twice**, after a maintenance that did exactly what
  it should. An idempotent writer was idempotent for as long as somebody kept the snapshots.
- **The memory can be kept without the snapshots**, in the same commit as the rows: in each snapshot, or in the table. A
  note elsewhere has the [old problem](F15-interrupted-commit.md) of two commits.
- **Keeping the snapshot is not enough.** Expiring cuts the lineage. If the snapshot of an operation is kept by a tag
  and one between it and the current one is expired, `lineage` does not find the operation any more.
- `decided` needs an expiry that notes which operations are in effect. Without it, a snapshot that is gone may have been
  expired, or taken back before that, and the strategy says so.

### What the maintenance says

Added in phase 7C. A review had asked whether a dry run changes anything. **It did.** With an expiry requested, the dry
run of every strategy expired snapshots, and that of `fenced` published a fence as well. It only left the files alone. A
trial confirmed that before anything was repaired, and the expected answers were committed first (`cab75ef`).

A dry run now works with the table as a file, without a catalog that it could commit to, and with an access to the
storage that can only read. Whoever runs a maintenance gets one of these words, and [18
trials](../../src/failure_lab/lakehouse/maintenance_experiment.py) compare each of them with the pointer of the catalog,
the metadata and the files:

| | Means | Exit code |
|---|---|---:|
| `planned` | Only asked. Nothing has changed, and nothing is promised | 0 |
| `nothing` | There was nothing to do, so there is no new fence either | 0 |
| `finished` | Everything that was wanted has been done | 0 |
| `untouched` | It cannot be shown that it is safe, and nothing has changed | 7 |
| `expired` | The metadata has changed, and deleting was put off. This is not a failure without effect | 7 |
| `unknown` | Nobody can say whether the catalog has accepted a change. Nothing was deleted | 8 |

| | `unreferenced` | `leases` | `fenced` |
|---|---|---|---|
| A dry run with an expiry | planned | planned | planned |
| Nobody else is there | finished | finished | finished |
| The same for the second time | nothing | nothing | nothing |
| A reader is registered | finished | expired | expired |
| PyIceberg may repeat refused commits | finished | finished | untouched |
| The catalog has expired, and the answer is lost | unknown | unknown | unknown |

- **A plan is a look at one moment.** It lists what has to stay true: nobody commits, goes back or signs in, the catalog
  accepts the changes that come first, and no file is replaced. A run can be given the plan. Then it decides again, and
  deletes nothing that is not in it, or that has another content.
- **A file is its path, and not its name.** Up to phase 7B, files were compared by their names. Partitions have
  directories, so two files can have one name. In a [test](../../tests/test_lakehouse_recovery.py), an orphan had
  protected itself with the name of a file that is needed. The other way round, a needed file would have been in danger.
  The results of F19 are the same as before: PyIceberg gives each file a name of its own.
- The logs of the writers only have names. If one is there twice, `by-report` refuses to choose.

## What shows that a cleaning was safe

| Evidence | Shows | Does not show |
|---|---|---|
| No snapshot refers to the file | That no reader of the table as it is now needs it | That nobody is about to publish it |
| The file is old | That it is old | That its writer is gone |
| The writer reported a failure | That it believed so | That the catalog agrees |
| Nobody is registered | That everybody who registers is gone, if all of them do | Who does not register |
| A fence was published after the list was made, and commits are not repeated | **That no commit from before can succeed** | That nobody reads |
| Every retained snapshot reads the same before and after | That nothing was lost that is still promised | That it was safe. The writer may still come |

The last line is what most checks do, and in `late-writer` it was satisfied. The table broke afterwards.

## Limitations

- One table, a local directory, small files, and a window of 1.5 seconds. Listing a large object storage takes long, and
  may cost money.
- The registry is a table of this lab, next to those of the catalog. Iceberg has none.
- Only commits to `main` were tested. A writer on another branch is not held by a fence on `main`.
- Compaction, delete files, and expiring by age or number were not tested. Neither were the cleaning procedures of other
  engines.
- With SQLite and PostgreSQL as the catalog, all commits are compared in one database. Other catalogs may compare in
  other ways.
