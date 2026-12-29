# Lakehouse reliability lab

Optional and experimental, in development for version 0.3.0. Neither the Explorer nor the public demo shows it yet.

```
Workload → writer → data files → Iceberg metadata → catalog → snapshot → reader → validation
```

A table format promises atomic commits, snapshots and safe concurrency. The question is the one of the
[roadmap](roadmap.md): which guarantees does it give, and which does it only seem to give? The tables are real Apache
Iceberg tables, written by real processes that are killed, stopped, and set against each other.

| Incident | Scenario | Question |
|---|---|---|
| – | `healthy` | Is every snapshot what the business meant, also after newer ones? |
| [F15](incidents/F15-interrupted-commit.md) | `interrupted-commit` | A writer died. Did its operation take place? |
| [F16](incidents/F16-concurrent-writers.md) | `concurrent-writers`, `trial contention` | Two writers met. Is the result still what both of them decided? When should one give up? |
| [F17](incidents/F17-rollback-time-travel.md) | `trial F17` | The table went back. What may be done again, and what did readers see before? |
| [F19](incidents/F19-orphan-files-expiration.md) | `trial F19` | Which files may be deleted, and what is forgotten with a snapshot? |

## The short answer

### Writing

98 runs, of 19 cases with up to 9 strategies. **No confirmed commit was lost, and no reader saw half a commit. 28 runs
reported success and left a wrong table all the same.** In 6 others, a writer said that it could not do its work.

| Strategy | What it relies on | Where it was wrong or gave up |
|---|---|---|
| `mark-first` | A note before the commit | Each crash before the confirmation: the operation is lost |
| `mark-after` | A note after the commit | Each crash after it: the operation is done twice |
| `inspect-files` | The files in the storage | Files that were never published, and repeated changes |
| `inspect-table` | The rows in the table | Repeated changes |
| `split-commit` | Its name in the snapshot, but two commits | A crash between them |
| `operation-id` | Its name in the snapshot | New orders with the same key, a second process with the same work. Gives up if files have changed |
| `fresh-handle` | The same, with the newest version of the table | The same, and everything that it had read before |
| `resubmit` | The same, and persistence | The same, and it overwrites the work of others |
| `conditional` | Name, reading and commit, all against one version | Nowhere in this matrix. It costs [more work](incidents/F16-concurrent-writers.md#without-a-fixed-order) |

All hypotheses held. They were written after reading the source of the library, so this says more about reading than
about foresight. A prediction for the [race without an order](incidents/F16-concurrent-writers.md#without-a-fixed-order)
was too strong.

### Going back, cleaning up, giving up

The table above is true for a table that nobody maintains. 148 more trials ask what happens to it afterwards. **`conditional`, which
was never wrong above, was wrong after a rollback and after an expiry**, without a single error:

| What was done to the table | What went wrong | What contained it |
|---|---|---|
| [It went back](incidents/F17-rollback-time-travel.md) to before a wrong operation | The wrong operation was published again, or the good ones after it never were | A decision about each operation, in the same commit as the rollback |
| [Its snapshots were expired](incidents/F19-orphan-files-expiration.md#what-is-forgotten) | 22 orders twice, because the names of the operations went with the snapshots | A memory in the table, or in each new snapshot |
| [Its orphans were deleted](incidents/F19-orphan-files-expiration.md#which-files-may-go) while a writer hung | The writer was told that it had succeeded, and the table could not be opened any more | An empty snapshot as a fence, or not deleting |
| [Its catalog was away, or locked](incidents/F16-concurrent-writers.md#with-an-end) | Writers waited without an end, or gave up too soon | Limits for conflicts and for time, and the answer "I do not know" |

This time, not all hypotheses held. Of 148 expected results, 5 were refuted, and so was one of six guesses about quantities. They stay
in the source next to what happened instead. 143 were committed before the code (`68aa4b5`). The five of `patient` were an answer to
a refuted one, written before its own first run. One of the
strategies also [failed in its first run](incidents/F19-orphan-files-expiration.md#the-first-run-was-wrong) and was repaired.

| Hypothesis | What happened |
|---|---|
| After a rollback, an old attempt is accepted, because the current snapshot is again the one that it knows. Four strategies | PyIceberg refuses it, [by the number of its snapshot](incidents/F17-rollback-time-travel.md#the-hypothesis-that-was-wrong) |
| `bounded` outlives an outage of two seconds | [Its attempts are over before that](incidents/F16-concurrent-writers.md#with-an-end) |
| `operation-id` rejects more operations than `bounded` | [About as many](incidents/F16-concurrent-writers.md#with-an-end) |

## Run it

```bash
uv sync --locked --extra lakehouse
uv run --extra lakehouse failure-lab lakehouse compare healthy --catalog sqlite    # without Docker
```

With PostgreSQL as the catalog, which is the documented setup, you need Docker Engine 25 and Compose 2.20.2 or later:

```bash
uv run --extra lakehouse failure-lab lakehouse up
uv run --extra lakehouse failure-lab lakehouse compare healthy
uv run --extra lakehouse failure-lab lakehouse compare interrupted-commit
uv run --extra lakehouse failure-lab lakehouse compare concurrent-writers
uv run --extra lakehouse failure-lab lakehouse evaluate    # everything: 98 runs, about three minutes
uv run --extra lakehouse failure-lab lakehouse storm       # many writers at once
uv run --extra lakehouse failure-lab lakehouse trial all   # F17, F19 and contention: 148 trials, about four minutes
uv run --extra lakehouse failure-lab lakehouse races       # what giving up costs: 27 races, about four minutes
uv run --extra lakehouse failure-lab lakehouse down
```

`--case` selects one case, and `--seed` and `--orders` change the data. `--jobs` says how many experiments run at the same
time. Exit codes are [those of the other commands](cli.md): 0 if every result is the documented one, 3 if one is not.
`evaluate` writes `reports/lakehouse/results-<catalog>.md` and `.json`, `trial all` writes `trials-<catalog>`, and `races` writes
`races-<catalog>`. `trial` also takes an incident (`F17`, `F19`, `contention`) or one family of trials, such as `cleaned`.

Look at the history of a table, or read it as it was. This needs no catalog:

```bash
uv run --extra lakehouse failure-lab lakehouse snapshots artifacts/lakehouse/<evaluation>/healthy--conditional
uv run --extra lakehouse failure-lab lakehouse snapshots artifacts/lakehouse/<evaluation>/healthy--conditional --at <snapshot>
```

## Technologies

Chosen on 2026-12-29, from the official documentation, the source of the library, and small trials.

| Question | Decision | Why |
|---|---|---|
| Implementation of Iceberg | [PyIceberg](https://py.iceberg.apache.org/) 0.12.0 | Writes real tables from Python, without a JVM: appends, overwrites, deletes, upserts, time travel. [New in 0.12.0](https://github.com/apache/iceberg-python/pull/3320): it repeats refused commits, and checks for conflicts, by itself. The version is held for that reason |
| Files | Parquet through PyArrow 27, in a local directory | The experiments are about which files belong to a snapshot, not about where they are |
| Catalog | SQL, in PostgreSQL 17.12. SQLite for tests and for use without Docker | A commit is one conditional `UPDATE` in the catalog. PyIceberg's documentation calls SQLite ["not built for concurrency"](https://py.iceberg.apache.org/configuration/#sql-catalog) and for development only. PostgreSQL also has a connection that can break |
| A second reader | DuckDB, which the lab has already | It reads the Parquet files that a snapshot refers to, so that not everything rests on the library under test |

PostgreSQL uses the image that the streaming lab has pinned already, in a project of its own. With SQLite, everything runs
in one directory.

Not used, because no question of this phase needs it:

| | What it would add | When it would be needed |
|---|---|---|
| S3-compatible storage | Failures between the lab and the storage. Iceberg does not rely on listing or renaming there | Losing files in transit, or conditional writes as a catalog |
| REST catalog | A server that commits, and that may say "I do not know" by itself | Comparing catalogs. `reply-lost` has the same doubt with PostgreSQL |
| Spark | Merge-on-read, compaction, and a second implementation that writes | F18 and F19, perhaps |
| Flink | Commits that are tied to checkpoints of a stream | Joining this lab with the streaming lab |
| DuckDB's `iceberg` extension | A reader of the metadata that is not PyIceberg | It is downloaded at run time, outside of `uv.lock` |

What PyIceberg 0.12 does not do matters as well: it writes no delete files. An update or a delete rewrites the data
files that it touches (copy-on-write). It expires snapshots, but [deletes no file](incidents/F19-orphan-files-expiration.md#what-pyiceberg-012-does-and-what-this-lab-does)
when it does so, and has no procedure for orphans.

## Architecture

```mermaid
flowchart LR
    W[Commands of the business] --> P[Writer<br/>a process of its own]
    P -->|1| D[Data files] --> M[2 Manifest] --> L[3 Manifest list] --> V[4 New metadata version]
    V -->|5 replace this version by that one| C[(Catalog)]
    C -->|points to| S[Current snapshot]
    S --> R[Readers<br/>PyIceberg and DuckDB]
    W --> O[Reference<br/>plain Python]
    R --> J{Compare}
    O --> J
```

Until step 5, nothing has happened, for any reader. The words are easily mixed up:

| | Is | Can exist without the next one |
|---|---|---|
| Data file | Rows, in Parquet. Never changed | Yes, and then it is no part of the table |
| Manifest | A list of data files, and which were added or removed | Yes |
| Manifest list | One snapshot: a list of manifests | Yes |
| Metadata file | One version of the table: its snapshots, its history, which one is current | Yes |
| Pointer in the catalog | **The table.** One line in PostgreSQL or SQLite | |
| Snapshot | The state after an operation. Identified by a number, with a parent | |

| Module | |
|---|---|
| `workload.py` | Commands of the business: place, register, pay, cancel, reprice, remove |
| `reference.py` | What they should lead to. Knows nothing of files, snapshots or attempts |
| `scenarios.py` | Strategies, faults and hypotheses |
| `writer.py` | The writer and its strategies. Does not import the reference |
| `observed.py` | The FileIO and the catalog of PyIceberg, with notes, and with a place to stop |
| `connection.py` | A connection that breaks between a commit and its answer |
| `inspection.py` | Looks at the storage and at the metadata from outside |
| `experiment.py` | Runs a case, checks that the fault took place, and judges |
| `precedence.py` | What was over before something else began, so that no accepted order contradicts it |
| `storm.py` | Many writers without a fixed order |
| `history.py`, `cleaning.py`, `contention.py` | The hypotheses of F17, F19 and of giving up |
| `history_experiment.py`, `cleaning_experiment.py`, `contention_experiment.py` | Their experiments, and their judges |
| `memory.py` | Five ways in which a table remembers what is done |
| `recovery.py` | Going back and expiring, with and without a note for those who come later |
| `past.py`, `follower.py` | Asking for a moment in the past. A consumer that keeps a copy |
| `maintenance.py`, `registry.py` | Expiring and deleting, in a process of its own. Who is at work |
| `campaign.py` | Runs all of these, and keeps the evidence |

From the other labs, it takes the journal, the comparison of states, and the record of code and versions. The strategies
and the format of the results are its own, because an operation that was rejected has no counterpart there.

### Ground truth

The reference applies the commands to a dictionary. For two writers, every order of their operations is a possible truth,
as long as it also explains what the writers have reported. The rules of the business exist twice, in the reference and in the writer, and a
test compares them with 400 random histories.

States are read twice: PyIceberg scans the snapshot, and DuckDB reads the files that the snapshot refers to. Both have to
agree. The list of files itself comes from PyIceberg in both cases. That is a limit of this check.

### A healthy table

Eight operations gave 10 snapshots and 9 versions of the metadata. In the end:

| | Current | Only needed for the past | Referred to by nothing |
|---|---:|---:|---:|
| Data files | 6 | 5 | 0 |
| Manifests | 5 | 8 | 0 |
| Manifest lists | 1 | 9 | 0 |
| Metadata files | 1 | 8 | 0 |

- **The table has 34 rows, and the directory has 70.** `select * from 'data/*.parquet'` gives all versions of an order at once.
- Each older snapshot still gave the state that it had when it was current, although later operations had replaced its files.
- **Two of the 10 snapshots were never current.** To change rows, PyIceberg makes a delete and an append, and publishes both
  in one commit. No reader could see the first one. But the history of the table lists it with a time of its own, so
  **time travel to that moment gives a state that nobody has ever seen**: 12 rows, where there had been 18 before and
  after. Time travel to a snapshot that is known to have been current does not have this problem.

## Guarantees, and who gives them

| Guarantee | Given by | Shown by |
|---|---|---|
| Files and snapshots do not change after they were written | The format | Older snapshots keep their state |
| A reader sees one whole snapshot | The format | A reader that asks all the time in `healthy`, and each state that was ever current |
| Files that are not published are invisible | The format | The storage after each crash of F15 |
| A commit replaces exactly the version that it knew | **The catalog.** The format demands it, and cannot do it | A test with a catalog that does not compare: a confirmed commit disappears |
| A refused commit is repeated on the new version | The library, since PyIceberg 0.12 | `independent-appends` |
| A change is refused if its files have changed | The library, by file and not by row | `neighbours`, `same-orders` |
| The operation is recognized when it is done again | The strategy, with a name in the snapshot | F15 |
| What was read is still true when it is committed | The strategy, `conditional` | `same-orders`, `stale-premise`, `zombie-writer` |
| A key exists once | **Nobody** | `same-new-order` |
| A snapshot in the metadata was current once | **Nobody.** The history lists others as well | [F17](incidents/F17-rollback-time-travel.md#asked-about-the-past) |
| A withdrawn operation does not come back | The strategy, if the rollback has said so | [F17](incidents/F17-rollback-time-travel.md#everything-is-sent-again) |
| An attempt from before a rollback is refused | The library, for version 2 of the format | [F17](incidents/F17-rollback-time-travel.md#the-hypothesis-that-was-wrong) |
| The files of a commit exist | **Nobody.** Neither the library nor the catalog looks | [F19](incidents/F19-orphan-files-expiration.md#which-files-may-go) |
| An operation is recognized after its snapshot is gone | The strategy, with a memory outside of the snapshot of the operation | [F19](incidents/F19-orphan-files-expiration.md#what-is-forgotten) |
| No commit from before the cleaning succeeds after it | An agreement between all writers, and a fence | [F19](incidents/F19-orphan-files-expiration.md#why-the-fence-holds-and-when-it-does-not) |
| Files of failed attempts are removed | **Nobody.** After a refusal, the library removes manifests, but no data files and no version of the metadata | F15, F16 |

**Exactly-once is not claimed.** What `conditional` achieved is that the effect of an operation appears once, in one table,
under these conditions: its name stays the same, its rows and its name are in one commit, every writer of the table does
the same, the snapshot is kept, and the table does not go back. `decided` does without the last two, if everybody who rolls back or
expires does so with its tools. Two tables are two commits, and nothing here connects them.

These words are kept apart, because each can be true without the others:

| | Says that |
|---|---|
| Atomicity of a commit | All of its changes become visible, or none |
| Visibility of a snapshot | Readers could see it. Being in the history does not show that |
| Correctness of the table | It has what the business meant |
| Correctness of the answer | The writer was told what really happened, or that nobody knows |
| Correctness of a recovery | Afterwards, what was decided is done, and nothing else |
| Integrity of the history | What the table says about its past is what readers saw |
| Safety of a maintenance | Nothing is gone that somebody still needs, or will commit |
| Idempotency | Doing it again changes nothing, for as long as the table remembers |

## Evidence

Under `artifacts/lakehouse/<evaluation>/<case>--<strategy>/`:

| File | Content |
|---|---|
| `warehouse/` | The table itself |
| `journal.jsonl` | Each step of each writer: files created, commits asked for, refused by whom, and confirmed |
| `<writer>-<attempt>.json`, `.log` | What a process was told to do, and what it printed |
| `cleaner-<attempt>-inventory.json` | F19: what the maintenance found, who needs it, and what it decided, before it deleted anything |
| `result.json` | Attempts, conflicts, verdict, divergences, and for each snapshot: parent, operation, files added and no longer referred to, state, and whether it was ever current |

`result.json` also has one look at the storage for each phase, with the files that are current, needed for the past,
referred to by nothing, or missing. A list of potential orphans is not a list of files to delete: a writer that is about
to commit has some too, and in `zombie-writer` they are published later.

For a later part of the Explorer, `result.json` is enough. It contains no path of the machine and no password. **The tables do**:
Iceberg writes absolute paths into its metadata, and so the name of a home directory. For the same reason, a table cannot
be moved to another place. Do not publish `warehouse/`.

## Resources

Measured on a machine with 22 threads, as single measurements and not as benchmarks:

| | PostgreSQL | SQLite |
|---|---:|---:|
| `evaluate` | 155 s, 98 runs | 83 s, 92 runs |
| Memory of all processes, at most | 782 MB | 711 MB |
| Memory of the container, limited to 128 MB | 49 MB | – |
| Evidence on disk | 27 MB | 26 MB |

The later parts, on the same machine, which was hot and slowed itself down:

| | `trial all`, PostgreSQL | `races`, PostgreSQL |
|---|---:|---:|
| Time | 246 s, 148 trials | 225 s, 27 races |
| Memory of all processes, at most | 773 MB | not measured |
| Memory of the container | 39 MB | not measured |
| Evidence on disk | 43 MB | 100 MB |

Half of the evidence of the races comes from three of them: `conditional` with 8 writers, and what it threw away.

The packages take about 250 MB, most of it PyArrow. The image of PostgreSQL is the one of the streaming lab. Without `--extra lakehouse`,
none of this is installed, and no other command loads it.

Nothing deletes evidence by itself. `down` removes the container and the catalog, and leaves the tables: `snapshots` still
works, but nobody can write to them any more. `down` names only the project of this lab.

PostgreSQL listens on `127.0.0.1:35433`, or on `LAKEHOUSE_POSTGRES_PORT`, with a generated password in
`artifacts/lakehouse/services.password`.

## Maintenance, step by step

For a table whose writers all have `commit.retry.num-retries` = 0 and load the table before they write. This is what
`fenced` and `decided` do, and not a recipe for a table that this lab has never seen.

1. **To go back:** stop the producer. Write down for each operation after the target whether it is to be repeated. Take the
   target from the log of versions, not from the list of snapshots. Go back, note the decisions and add a mark, in one commit.
2. **To expire:** note in the same commit which operations of the expired snapshots are in effect.
3. **To delete:** make a dry run first, and read the inventory. List the files, publish a fence, ask who reads, read what is needed, and
   delete what is on the list and not needed.
4. **If one of these cannot be shown, do not delete.** Files that are left behind cost space. The others cost the table.

The lab itself deletes files only in a warehouse that one of its experiments has made and marked with a file named `DISPOSABLE`.
Tables of F15 and F16, and of anybody else, do not have it, and the lab [refuses](../tests/test_lakehouse_recovery.py) to touch them.

## Tests

```bash
uv run --extra lakehouse pytest tests/test_lakehouse_core.py tests/test_lakehouse_tables.py     # no service
uv run --extra lakehouse failure-lab lakehouse up
FAILURE_LAB_LAKEHOUSE=1 uv run --extra lakehouse pytest tests/test_lakehouse_live.py            # both matrices
FAILURE_LAB_LAKEHOUSE=1 uv run --extra lakehouse pytest tests/test_lakehouse_trials_live.py     # F17, F19 and contention
```

`test_lakehouse_recovery.py` and `test_lakehouse_limits.py` need no service either.

Some tests break the lab on purpose: a catalog that does not compare versions, a fault that never happens, one at another
point than the case says, a table where the library repeats commits behind the back of `conditional`, a fence that is no snapshot, a
list of files that is made too late. Each must be noticed.

## Limitations

- PyIceberg 0.12.0 only. Other engines repeat, check and clean up in other ways.
- One machine, one local directory, small files, one table without partitions. Nothing here is about throughput.
- Object storage, REST catalogs, delete files, branches, and commits to several tables were not tested.
- Killing a process is not a loss of power. PyIceberg does not force its files to the disk before it commits.
- Rollback, expiry and cleaning were tested with [one producer and one table](incidents/F17-rollback-time-travel.md#limitations), and
  the deletion of files is [code of this lab](incidents/F19-orphan-files-expiration.md#limitations), not of Iceberg.
- What remains to be done is in the [backlog](backlog.md).
