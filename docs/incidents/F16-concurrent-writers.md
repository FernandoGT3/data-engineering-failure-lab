# F16: Concurrent lakehouse writers

**Mechanisms studied:** optimistic concurrency, who detects which conflict, lost updates, premises that are no longer
true, repetitions inside a library, writers that come back

Part of the optional [lakehouse lab](../lakehouse.md).

## Context

A writer of Iceberg takes no lock. It loads a version of the table, prepares the next one, and asks the catalog to replace
exactly the version that it knew. If another writer was faster, the catalog refuses. That much is certain, and it is
less than it seems. "Nobody has changed the table since I loaded it" and "what I decided is still right" are two statements.

| | Example |
|---|---|
| Conflict that can be repeated | Two writers add different orders. The second one only has to build on the new version |
| Conflict of the business | One takes a payment while the other one cancels the order, because it is not paid |
| Conflict that nobody reports | Both look, find no order `ord-00013`, and add it |

## Hypotheses

Committed in `scenarios.py` before there was a writer (`2e5b8e1`), after reading the source of PyIceberg 0.12:

1. No commit that was confirmed is lost, with any strategy.
2. Appends never fail for good: PyIceberg repeats them by itself.
3. PyIceberg refuses to repeat a change if the files that it touches have changed. It then rejects changes to different
   orders of one file as well, although they do not disturb each other.
4. That check protects what the library has read, and not what the application has read before. Loading the table again
   between planning and writing turns the check off.
5. Sending refused rows again overwrites the work of the other writer.
6. Appends are not checked at all, so two writers can add the same key.
7. An operation that two processes do at the same time is done twice, even if it has a name, unless the look for the name
   and the commit refer to the same version.
8. A writer that dies inside the transaction of the catalog does not disturb the others.

## Injection

Two processes start from the same snapshot. The second one stops itself with `SIGSTOP` at a known moment, which the lab
sees in `/proc`. The first one does its work and commits. Then the second one goes on (`SIGCONT`), exactly where it was.
So each race happens each time, in the same way.

| Case | First writer | Second writer, and where it waits |
|---|---|---|
| `independent-appends` | Adds orders | Adds others. Everything is written, the catalog not asked yet |
| `stale-append` | Adds orders, twice | Adds others. Nothing is written yet |
| `neighbours` | Pays orders | Raises prices of other orders, which are in the same data file |
| `same-orders` | Pays orders | Raises the prices of the same orders |
| `same-orders-late` | The same | The same, but everything is written |
| `stale-premise` | Pays orders | Cancels them, because they were not paid |
| `remove-and-change` | Removes orders | Raises their prices |
| `same-new-order` | Registers new orders | Registers the same, because they were not there |
| `killed-writer` | Pays orders | Raises their prices, is killed inside the transaction of the catalog, and is started again |
| `zombie-writer` | – | Adds orders and hangs. Another process does the same operation. Then the first one goes on |

A result is right if some order of the operations, one after the other, gives the same table **and the same reports**. An
order that is cancelled in the table, while a writer has reported its payment, is not right, even if the table could be.
The order also has to respect the clock: an operation that was reported as done before another one began comes before it.
This was added later, and changed no result.

## Strategies

All of them name their operation in the snapshot, as in [F15](F15-interrupted-commit.md#strategies).

| | If the table has changed since it planned |
|---|---|
| `operation-id` | PyIceberg decides: it repeats the commit, or raises an error |
| `fresh-handle` | It never notices, because it loads the table again just before it writes |
| `resubmit` | Sends the same rows again |
| `conditional` | Starts again: looks for its name, reads, plans. PyIceberg may not repeat by itself |

`conditional` needs a property of the table, `commit.retry.num-retries` = 0, and refuses to work without it.

## Reproduce

```bash
uv run --extra lakehouse failure-lab lakehouse compare concurrent-writers
uv run --extra lakehouse failure-lab lakehouse compare concurrent-writers --case zombie-writer --catalog sqlite
uv run --extra lakehouse failure-lab lakehouse storm          # many writers, and nobody decides the order
uv run --extra lakehouse failure-lab lakehouse trial contention   # outages, and neighbours that hang
uv run --extra lakehouse failure-lab lakehouse races          # 27 races, about four minutes
```

## Results

Seed 42, 12 orders: 40 runs. 21 right, 6 rejected, and **13 wrong while every writer reported success**.

| | `operation-id` | `fresh-handle` | `resubmit` | `conditional` |
|---|---|---|---|---|
| `independent-appends`, `stale-append` | right | right | right | right |
| `neighbours` | rejected, needlessly | right | right | right |
| `same-orders` | rejected | **3 payments lost, -313.32** | **the same** | right |
| `same-orders-late` | rejected | rejected | **the same** | right |
| `stale-premise` | rejected | **3 paid orders were cancelled** | **the same** | right |
| `remove-and-change` | rejected | **3 removed orders are back** | **the same** | right |
| `same-new-order` | **2 orders twice, +304.39** | **the same** | **the same** | right |
| `killed-writer` | right | right | right | right |
| `zombie-writer` | **3 orders twice** | **the same** | **the same** | right |

All hypotheses held.

- **Rejecting is a good answer.** The table is right, and the writer knows that its operation did not take place. What to
  do then is a decision, and `resubmit` shows a bad one.
- **The more current handle was the worse one.** With `fresh-handle`, the library got a table without any conflict, and rows
  that had been calculated from an older one. Loading the table again "to be safe" removed the only evidence.
- **PyIceberg has a check for changes, and none for additions.** `upsert`, its operation for "insert if it is not there", did
  not help: it looks, and then appends. Iceberg knows identifier fields, but does not enforce that they are unique.
- **A repetition that nobody sees is still a repetition.** In `zombie-writer`, the catalog refused the first process. The
  library repeated the commit on top of a table that already contained the operation, with its name. The strategy had
  looked for the name, but on an older version. `conditional` is told about the refusal and looks again.
- **`stale-premise` leaves a table that looks right.** The orders are cancelled, and no total is wrong for cancelled
  orders. Only the first writer knows that they were paid, and it has reported so. A comparison of tables does not find
  this. The lab does, because it also compares what the writers have said.

### A writer that hangs

In `killed-writer`, the second writer stops between its `UPDATE` and its `COMMIT`. PostgreSQL keeps the row of the table
locked, and the first writer **waits**. When the process dies, PostgreSQL notices the closed connection, takes the
`UPDATE` back, and the first writer goes on. Nothing is lost.

But a process that hangs does not close its connection. Until somebody ends it, nobody can commit to this table. Readers are
not affected. `conditional` sets no time limit for that. The strategies [with an end](#with-an-end) do.

### Without a fixed order

`storm` lets writers race, each with orders of its own. Four predictions were written down before the first run:

| Catalog, writers | Strategy | Done | Rejected | Refused commits | Data files left behind |
|---|---|---|---|---|---|
| PostgreSQL, 6 × 10 | `operation-id` | 60 of 60 | 0 | 34 | 0 |
| | `conditional` | 60 of 60 | 0 | 247 | 247 |
| The same again | `operation-id` | 40 of 60 | 2 | 30 | 2 |
| | `conditional` | 60 of 60 | 0 | 257 | 257 |
| SQLite, 6 × 10 | `operation-id` | 50 of 60 | 1 | 44 | 1 |
| | `conditional` | 60 of 60 | 0 | 248 | 248 |
| PostgreSQL, 12 × 5 | `operation-id` | 40 of 60 | 4 | 52 | 4 |
| | `conditional` | 60 of 60 | 0 | 502 | 502 |

- No operation that was reported as done is missing, and none is there twice. No operation that was rejected is there.
- **One prediction was too strong.** `operation-id` was expected to be rejected sometimes, because PyIceberg gives up after
  four repetitions. In the first run it never was. It depends on chance. (A writer stops at its first rejection, so
  "40 of 60" are 2 rejected operations and 18 that were not tried.)
- **`conditional` pays for its certainty.** It writes its data files again each time: four to eight times as many as
  the table keeps. PyIceberg keeps the data files and only writes new metadata.

### With an end

`conditional` repeats until it succeeds. That is right, and nobody can say when it is over. So there are two strategies
that do the same and give up. Their hypotheses are in [`contention.py`](../../src/failure_lab/lakehouse/contention.py),
committed before their code (`68aa4b5`), except for `patient`, which is an answer to a result.

| | `bounded` | `patient` |
|---|---|---|
| Gives up after | 8 attempts, or 10 seconds | 8 refusals, or 10 seconds |
| Before each new attempt | A random pause, of up to 0.02 seconds, and twice as much each time, up to 1 second | The same |
| Timeouts of PostgreSQL | For a lock, for a statement, and for a transaction that does nothing | The same |

What an error means decides what the writer may say:

| | For example | Then |
|---|---|---|
| **Refused** | Another version is current. A lock was not free in time. PostgreSQL has undone the transaction | It did not take place. Plan again |
| **Permanent** | A mistake in the program | It did not take place. Stop, and report a rejection |
| **Unknown** | The connection broke during the commit | Never report a rejection. Look for the operation in the table |

If the operation is not in the table after an unknown result, the old attempt may still be under way. It can only replace the version
that it knew. A new attempt that is planned on the same version excludes it, because only one of the two can succeed. As soon as
the table has moved on, the old one has failed for good. If the limits are reached before that is clear, the writer
says that it does not know, with exit code 6.

| | `conditional` | `bounded` | `patient` |
|---|---|---|---|
| The catalog commits, and the answer is lost | error, unknown | right | right |
| The same, and the catalog stays away | error, unknown | unknown, after 1.3 to 1.4 s | unknown, after 9.4 to 9.7 s |
| No catalog for two seconds | error, unknown | **unknown**, not right as predicted | right |
| Another writer hangs in the transaction of its commit | **waits without an end** | right, after 0.3 to 0.4 s | right |
| Somebody without timeouts holds the row of the table | **waits without an end** | rejected, after 5.5 to 6.2 s | rejected |

- **One limit for two dangers was one too few.** Eight attempts are meant for conflicts, and are used up in an outage of two seconds. `bounded` never
  said anything wrong, but it stopped working for no good reason. In `patient`, what does not reach the catalog only costs time.
- **A timeout protects the others, not the one who has it.** `idle_in_transaction_session_timeout` ends the transaction of the
  writer that hangs. If only the waiting writer has limits, it can give up, but nobody can commit.
- "Without an end" was observed for 14 seconds, which is longer than any limit of the others.
- The times are from two runs, one of them with more work for the machine than it has threads. When the second writer meets
  the one that hangs, most of that one's timeout of a second is already over.
- **The stopwatch was wrong at first.** It began with the process of the writer, and not with the operation. On a machine that was
  too hot and busy, the start alone took nine seconds. Three writers that would have ended in time were called stuck. The
  first times in this table also contained the start. Now they begin when the writer begins the operation.
- In all 19 cases of F15 and F16, `bounded` was right, as `conditional` was.

`races` compares them. Each writer has 10 operations, and stops at its first rejection. Three races each, one after the other:

| Writers | | Done | Rejected | Refused commits | Data files written for each one kept | Seconds | Longest wait of an operation |
|---|---|---|---:|---:|---:|---:|---:|
| 2 | `operation-id` | 60 of 60 | 0 | 2 to 5 | 1.0 | 0.8 to 0.9 | 0.4 s |
| | `conditional` | 60 of 60 | 0 | 16 to 18 | 1.8 to 1.9 | 0.8 to 0.9 | 0.2 s |
| | `bounded` | 60 of 60 | 0 | 5 to 9 | 1.3 to 1.5 | 0.8 to 0.9 | 0.5 s |
| 4 | `operation-id` | 120 of 120 | 0 | 17 to 21 | 1.0 | 1.9 to 2.1 | 1.7 s |
| | `conditional` | 120 of 120 | 0 | 90 to 110 | 3.3 to 3.8 | 2.0 to 2.1 | 0.7 s |
| | `bounded` | 120 of 120 | 0 | 26 to 37 | 1.7 to 1.9 | 2.2 to 2.4 | 1.7 s |
| 8 | `operation-id` | 155 of 240 | 9 | 31 to 43 | 1.1 | 3.0 to 3.2 | 1.8 s |
| | `conditional` | 240 of 240 | 0 | 430 to 442 | 6.4 to 6.5 | 5.5 to 6.6 | 3.5 s |
| | `bounded` | 158 of 240 | 10 | 88 to 97 | 2.6 to 3.1 | 3.4 to 3.7 | 2.2 s |

- **Every report was true, in all 27 races.** Nothing that was reported as done is missing or there twice. Nothing that was
  rejected is there. The order in the table never contradicts the clock: what was over before something else began comes first.
- **No strategy is the best one.** With 8 writers, `conditional` did everything, and threw away 1312 data files for 240 that it kept.
  `bounded` threw away 280 for 158, and left 82 operations to somebody else. Which is better depends on what a late
  operation costs, and what a missing one does.
- **Of six guesses, one was wrong.** `operation-id` was expected to reject more operations than `bounded`, and rejected 9 against 10. That
  `bounded` is slower with 2 writers was counted as right, but the difference is smaller than the one between two races.
- **The table is one run, and not a rate.** In three later runs, on a busy machine, on slower cores and in CI, writers were
  rejected with 4 of them already: `bounded` in each run, `operation-id` in two, `conditional` never. With 8, `bounded`
  did 102 to 157 of 240. The same five guesses held, the same one was wrong, and every report was true again.
- The seconds with 8 writers cannot be compared directly, because `bounded` did less work in them.
- `operation-id` is cheap because PyIceberg uses the same data files again. That is right for rows that do not depend on the
  work of others. It also means that [no fence can protect the table](F19-orphan-files-expiration.md#why-the-fence-holds-and-when-it-does-not).

## Learnings

- **Read, decide and commit against one version**, and start with the reading if it is refused.
- **Know what your library repeats.** This behavior is [new in PyIceberg 0.12](https://github.com/apache/iceberg-python/pull/3320).
  With an update of a dependency, "the commit fails" became "the commit succeeds later".
- **A constraint needs somebody who enforces it.** In a database, a unique key would have refused `same-new-order`.
- **Compare reports as well as tables.** `stale-premise` cannot be seen in the table at all.
- **"I do not know" has to be a possible answer** of a writer, and different from "no".
- **Limit conflicts by their number, and outages by time.**

## Limitations

- Two writers and one meeting in each case. `storm` has up to twelve, but only adds orders.
- `conditional` never gives up and does not wait between attempts. `bounded` and `patient` do, with limits that were
  chosen for this lab and not measured for any other.
- The races only add orders, on a table with one row for each file, on one machine.
- One machine, small files, copy-on-write. Writers that produce delete files can have conflicts of other kinds.
- Other libraries and engines decide differently what to repeat. These results are about PyIceberg 0.12.0.
