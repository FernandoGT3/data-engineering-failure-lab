# Backlog of the lakehouse lab

What the experiments have recommended, and what became of it. The [roadmap](roadmap.md) has the questions of whole
phases. This page has the smaller pieces.

> This is an **addition**. A consolidated list of 64 items is kept outside of this repository, and nothing here replaces
> it, removes anything from it, or changes a number in it. LH-06 to LH-12 were proposed in the review of F15 and F16. From
> LH-13 on, the numbers are proposals from F17 and F19, and have to be confirmed there.

> LH-21 and LH-22 are proposals from the review of F17 and F19. This page ended at LH-20, so they are the next free numbers here.
> Whether they are free in the external list as well has to be confirmed there, and so do LH-23 to LH-27.

## Investigated

| | Recommendation | Result | Open |
|---|---|---|---|
| F15, F16 | Interrupted commits, concurrent writers | [F15](incidents/F15-interrupted-commit.md), [F16](incidents/F16-concurrent-writers.md) | – |
| LH-06 | Limited repetitions, pauses, random parts | [`bounded` and `patient`](incidents/F16-concurrent-writers.md#with-an-end) | Good values for the limits. Those of this lab are examples |
| LH-07 | Keep the identity of an operation after an expiry | [Three memories survive it](incidents/F19-orphan-files-expiration.md#what-is-forgotten), each with a condition | When entries may be removed (LH-14) |
| LH-08 | A second reader of the metadata, independent of PyIceberg | [It exists](lakehouse.md#a-second-reader-of-the-metadata), runs after each experiment, and found two mistakes | It knows what this lab writes. Another engine would be stronger |
| LH-09 | Writers that hang, timeouts of the catalog | [Timeouts of PostgreSQL](incidents/F16-concurrent-writers.md#with-an-end) end the wait on both sides | Catalogs that are servers |
| LH-11 | Snapshots that exist, and states that were published | [They differ in two ways](incidents/F17-rollback-time-travel.md#asked-about-the-past) | A time of publication that does not come from the writer (LH-16) |
| LH-12 | Cleaning while writers are at work | [A fence is safe under conditions](incidents/F19-orphan-files-expiration.md#why-the-fence-holds-and-when-it-does-not), a window is not | Readers and other branches |
| LH-13 | An agreement on what everybody carries on who adds a snapshot | [A contract, and strategies that notice a breach](lakehouse.md#the-memory-of-a-table) | Writers that have never heard of it. Several producers |
| LH-21 | A dry run that changes nothing, and a maintenance that says what it did | [Done](incidents/F19-orphan-files-expiration.md#what-the-maintenance-says). Proposed as P1 | – |
| LH-22 | Compare files by their whole path | [Done](incidents/F19-orphan-files-expiration.md#what-the-maintenance-says). Proposed as P2 | Links and other storage are refused, not supported |
| F18 | Schema and partition evolution | [F18](incidents/F18-schema-partition-evolution.md) | Partitions by time and by bucket (LH-23), and format 3 |

## Open

| | Recommendation | Why | Priority |
|---|---|---|---|
| LH-10 | Delete files and merge-on-read | Other conflicts, and files that need each other. PyIceberg 0.12 does not write them | P2 |
| LH-14 | Shorten a ledger, with a mark for "all up to here" | It grows by about 100 bytes for each operation, in every version of the metadata | P2 |
| LH-15 | Use the data files again if the plan has not changed after a refusal | Most of what [`conditional` wrote in races](incidents/F16-concurrent-writers.md#with-an-end) was thrown away, though the rows were the same | P2 |
| LH-16 | Note when a commit was accepted, by the clock of the catalog | Nothing in a table says when readers could see a snapshot | P2 |
| LH-17 | Repeat `hung-writer` with version 3 of the format | What refused the old attempt is checked for version 2 only. For version 3, PyIceberg has another check | P2 |
| LH-18 | Fairness between writers, or one writer for many producers | Under contention, some operations [wait much longer than others](incidents/F16-concurrent-writers.md#with-an-end) | P2 |
| LH-19 | Registrations that end by themselves, together with a fence | `leases` stops at the first dead writer, and an expiry alone would be a window again | P2 |
| LH-20 | Tell the PyIceberg project what was found | A rollback to a snapshot that was never current, a history that is silently wrong after an expiry, and a `ValueError` where a conflict is meant. Nothing has been reported yet, and the current version has to be checked first | P2 |
| LH-23 | Partitions by month, day, bucket and truncated value | Writing them takes `pyiceberg-core`, which is not locked here. F18 only has [partitions from whole columns](incidents/F18-schema-partition-evolution.md#limitations), and they are not what most tables have | P2 |
| LH-24 | Require a version of the meaning in the commit | Nothing in the format can. A [fence](incidents/F18-schema-partition-evolution.md#an-old-application-goes-on) does it for who raises it, and nobody forces them to | P2 |
| LH-25 | Look for columns that nobody can remove or read any more, before a change | PyIceberg accepts [two changes](incidents/F18-schema-partition-evolution.md#what-the-owner-can-change) after which a table cannot be read or only grows. A check before the commit could refuse them | P2 |
| LH-26 | Notice columns that an old application has erased | [Copy-on-write](incidents/F18-schema-partition-evolution.md#an-old-application-goes-on) writes back what it knows of a row. A comparison of null values before and after a commit might show it | P2 |
| LH-27 | A second engine on the same tables | Both readers of this lab were written or chosen by the same people, and only PyIceberg writes | P2 |

Nothing was reported to the PyIceberg project yet, and F18 adds
[candidates](incidents/F18-schema-partition-evolution.md#learnings) to LH-20: a commit that is repeated with files of
other partitions, partitions that are found by the name of a column, fewer decimals, and a column of earlier partitions
that can be removed. Each needs a small example against the current version first.

One thing is open in the streaming lab, and not only on this branch: the image of Debezium
[cannot be pinned for long](limitations.md#streaming), so CI of `main` and the publication of the demo fail as well, once
its digest is gone. It has no number here, because it is not about the lakehouse lab.

Also still open from before: object storage, REST catalogs, a loss of power, commits to several tables, and other
engines on the same table.
