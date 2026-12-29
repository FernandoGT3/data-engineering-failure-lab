# Backlog of the lakehouse lab

What the experiments have recommended, and what became of it. The [roadmap](roadmap.md) has the questions of whole
phases. This page has the smaller pieces.

> This is an **addition**. A consolidated list of 64 items is kept outside of this repository, and nothing here replaces
> it, removes anything from it, or changes a number in it. LH-06 to LH-12 were proposed in the review of F15 and F16. From
> LH-13 on, the numbers are proposals from F17 and F19, and have to be confirmed there.

## Investigated

| | Recommendation | Result | Open |
|---|---|---|---|
| F15, F16 | Interrupted commits, concurrent writers | [F15](incidents/F15-interrupted-commit.md), [F16](incidents/F16-concurrent-writers.md) | – |
| LH-06 | Limited repetitions, pauses, random parts | [`bounded` and `patient`](incidents/F16-concurrent-writers.md#with-an-end) | Good values for the limits. Those of this lab are examples |
| LH-07 | Keep the identity of an operation after an expiry | [Three memories survive it](incidents/F19-orphan-files-expiration.md#what-is-forgotten), each with a condition | When entries may be removed (LH-14) |
| LH-09 | Writers that hang, timeouts of the catalog | [Timeouts of PostgreSQL](incidents/F16-concurrent-writers.md#with-an-end) end the wait on both sides | Catalogs that are servers |
| LH-11 | Snapshots that exist, and states that were published | [They differ in two ways](incidents/F17-rollback-time-travel.md#asked-about-the-past) | A time of publication that does not come from the writer (LH-16) |
| LH-12 | Cleaning while writers are at work | [A fence is safe under conditions](incidents/F19-orphan-files-expiration.md#why-the-fence-holds-and-when-it-does-not), a window is not | Readers and other branches |

## Open

| | Recommendation | Why | Priority |
|---|---|---|---|
| LH-08 | A second reader of the metadata, independent of PyIceberg | DuckDB reads the rows by itself, but PyIceberg tells it which files to read. A mistake there would be seen by nobody | P2 |
| LH-10 | Delete files and merge-on-read | Other conflicts, and files that need each other. PyIceberg 0.12 does not write them | P2 |
| LH-13 | An agreement on what everybody carries on who adds a snapshot | The maintenance of this lab [made a table forget its operations](incidents/F19-orphan-files-expiration.md#the-first-run-was-wrong). A compaction or a manual repair can do the same | P1 |
| LH-14 | Shorten a ledger, with a mark for "all up to here" | It grows by about 100 bytes for each operation, in every version of the metadata | P2 |
| LH-15 | Use the data files again if the plan has not changed after a refusal | Most of what [`conditional` wrote in races](incidents/F16-concurrent-writers.md#with-an-end) was thrown away, though the rows were the same | P2 |
| LH-16 | Note when a commit was accepted, by the clock of the catalog | Nothing in a table says when readers could see a snapshot | P2 |
| LH-17 | Repeat `hung-writer` with version 3 of the format | What refused the old attempt is checked for version 2 only. For version 3, PyIceberg has another check | P2 |
| LH-18 | Fairness between writers, or one writer for many producers | Under contention, some operations [wait much longer than others](incidents/F16-concurrent-writers.md#with-an-end) | P2 |
| LH-19 | Registrations that end by themselves, together with a fence | `leases` stops at the first dead writer, and an expiry alone would be a window again | P2 |
| LH-20 | Tell the PyIceberg project what was found | A rollback to a snapshot that was never current, a history that is silently wrong after an expiry, and a `ValueError` where a conflict is meant. Nothing has been reported yet, and the current version has to be checked first | P2 |

Also still open from before: object storage, REST catalogs, a loss of power, commits to several tables, and other engines on
the same table. [F18](roadmap.md#phase-7-lakehouse-reliability-lab), about schemas and partitions, is the next incident with a reserved number.
