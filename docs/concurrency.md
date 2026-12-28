# Concurrency model

**One writer per run, any number of runs.** Nothing here claims more than that.

## Between runs

Every run has its own directory: database, landing zone, journal, dbt target and dbt logs. Nothing is
shared on disk except the source code.

| Where experiments run | Isolation |
|---|---|
| Separate processes (`evaluate`, Dagster) | Complete, and in parallel |
| Threads of one process | Correct, but dbt is used by one at a time |

dbt finds the database through an environment variable and keeps process-wide state. Without the lock
around it, threads wrote to each other's databases: removing it makes a test fail.

## Within a run

Whoever creates attempts for a run holds `run.lock`, an exclusive `flock`. Anyone else is refused at
once with `RunLocked`; nothing waits, because the one who holds the lock is already doing the work.

```
$ failure-lab resume 52d3ef
refused: 20261228T163207Z-missing-delivery-resilient-52d3ef is in use ({"pid": 3868140})
```

| Situation | What happens |
|---|---|
| The holder is killed | The kernel releases the lock. There is no stale lock file to clean up |
| The supervisor is killed, its child is still writing | **Still locked.** The child holds the same open file, and the lock ends with the last holder |
| The lock is released normally | By closing the file, never by unlocking, which would also take it from a child |
| A run was abandoned | The next one to get the lock closes the open attempt, records what consumers could see, and continues |

The process id in the file only explains a refusal. It is never used to decide who owns the run.

### Readers

| Reader | While a publication is being written |
|---|---|
| Another connection in the same process | Sees the previous generation until the commit |
| Another process | DuckDB refuses to open the file. A refusal, not a wrong answer |

That is why the [history](observability.md) reads files and never the database. The database is
closed after every dbt invocation, so other processes can read it between steps.

## Evidence

Seed 7, 20,000 orders, 48,018 events per experiment, on a laptop. Six processes started together: two
separate experiments, and four that tried to resume the same run.

| Process | Result |
|---|---|
| `partial-write`, killed twice | 3,605,854.38, correct |
| `partial-delivery` | 3,605,854.38, correct |
| `resume`, one of four | 3,605,854.38, correct: 1 attempt, generations 1 to 5 |
| `resume`, the other three | Refused, exit code 1 |

All of it took 29 seconds.

| Criterion | Test |
|---|---|
| Isolation, no mixed artifacts | `test_experiments_in_parallel_processes_give_the_same_results_as_one_by_one`, and the same for threads |
| No duplicated effects | `test_simultaneous_resumes_have_the_effect_of_one` |
| No corrupted publication | `test_a_reader_never_sees_a_publication_that_is_not_committed` |
| Predictable refusal | `test_a_second_writer_is_refused_and_changes_nothing` |
| Recovery after a kill | `test_the_lock_of_a_killed_process_is_released` |
| Orphaned child | `test_the_run_stays_locked_while_an_orphaned_child_is_still_working` |

The tests synchronize with pipes, a FIFO and barriers, not with sleeps of a guessed length.

## Limitations

- `flock` coordinates processes on one machine. Over network file systems it may not work at all.
- There is no distributed lock, and no support for two writers in one database.
- The lock is advisory. A program that opens `lab.duckdb` without taking it is stopped only by
  DuckDB, and only while a connection is open.
