# Backlog

What the experiments have recommended, and what became of it. The [roadmap](roadmap.md) has the questions of whole
phases. This page has the smaller pieces.

> This is an **addition**. A consolidated list of 64 items is kept outside of this repository, and nothing here replaces
> it, removes anything from it, or changes a number in it. LH-06 to LH-12 were proposed in the review of F15 and F16. From
> LH-13 on, the numbers are proposals from F17 and F19, and have to be confirmed there.

> LH-21 and LH-22 are proposals from the review of F17 and F19. This page ended at LH-20, so they are the next free numbers here.
> Whether they are free in the external list as well has to be confirmed there, and so do LH-23 to LH-27. What is about the
> whole project has names that begin with OPS, for the same reason. [The last section](#for-the-external-list) proposes
> what belongs to what.

## Lakehouse: investigated

| | Recommendation | Result | Open |
|---|---|---|---|
| F15, F16 | Interrupted commits, concurrent writers | [F15](incidents/F15-interrupted-commit.md), [F16](incidents/F16-concurrent-writers.md) | – |
| LH-06 | Limited repetitions, pauses, random parts | [`bounded` and `patient`](incidents/F16-concurrent-writers.md#with-an-end) | Good values for the limits. Those of this lab are examples |
| LH-07 | Keep the identity of an operation after an expiry | [Three memories survive it](incidents/F19-orphan-files-expiration.md#what-is-forgotten), each with a condition | When entries may be removed (LH-14) |
| LH-08 | A second reader of the metadata, independent of PyIceberg | Done, for what this lab writes. [It exists](lakehouse.md#a-second-reader-of-the-metadata), runs after each experiment, and found two mistakes | Another engine would be stronger (LH-27) |
| LH-09 | Writers that hang, timeouts of the catalog | [Timeouts of PostgreSQL](incidents/F16-concurrent-writers.md#with-an-end) end the wait on both sides | Catalogs that are servers |
| LH-11 | Snapshots that exist, and states that were published | [They differ in two ways](incidents/F17-rollback-time-travel.md#asked-about-the-past) | A time of publication that does not come from the writer (LH-16) |
| LH-12 | Cleaning while writers are at work | [A fence is safe under conditions](incidents/F19-orphan-files-expiration.md#why-the-fence-holds-and-when-it-does-not), a window is not | Readers and other branches |
| LH-13 | An agreement on what everybody carries on who adds a snapshot | Done, as a contract: [it is written down, and strategies notice a breach](lakehouse.md#the-memory-of-a-table) | It binds nobody who has never heard of it. Several producers |
| LH-21 | A dry run that changes nothing, and a maintenance that says what it did | [Done](incidents/F19-orphan-files-expiration.md#what-the-maintenance-says). Proposed as P1 | – |
| LH-22 | Compare files by their whole path | [Done](incidents/F19-orphan-files-expiration.md#what-the-maintenance-says). Proposed as P2 | Links and other storage are refused, not supported |
| F18 | Schema and partition evolution | Done: [F18](incidents/F18-schema-partition-evolution.md) | Partitions by time and by bucket (LH-23), and format 3 |

## Lakehouse: open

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

Also still open from before: object storage, REST catalogs, a loss of power, commits to several tables, and other
engines on the same table.

## The whole project

| | Recommendation | State | Open | Priority |
|---|---|---|---|---|
| OPS-01 | An image of Kafka Connect that can be made again | Done in 0.3.0: [built from an official image and a signed release](streaming.md#the-image-of-kafka-connect) | – | – |
| OPS-02 | Keep what the lab depends on, for years | Partly. Pins stop changes, not deletions. The maintainer has a copy of the image of 0.2.0 | A copy of the images, the connector and the Python packages of each release, with hashes, and a test that builds from the copy alone | P1 |
| OPS-03 | Keep the evidence, for years | Partly. The site of each release is [attached to it](releasing.md#4-tag-and-release), and so is the last one of 0.2.0 | Logs, journals and tables are only in artifacts that GitHub deletes, or on one machine | P2 |
| OPS-04 | Notice early that something can no longer be downloaded | Only when somebody runs CI, or cannot install the lab | A run of CI by the calendar, or a small check of every pinned address | P1 |
| OPS-05 | Tests that cost less time | All of them take about 25 minutes on CI, in nine jobs side by side, and most of an hour on a laptop | Python starts often and slowly, and the tests of the Explorer start a browser for each page. [Measure](observability.md) first | P2 |
| OPS-06 | Try the Explorer in other browsers, for each release | By hand, in [WebKit](explorer.md#limitations) | An automatic run in Firefox and WebKit, on CI | P2 |
| OPS-07 | **Check the settings that are really in use, in every lab.** What a file or a variable asks for is not what runs, until somebody has asked the running system | Done for Kafka Connect in 0.3.0 | [The rest](#settings-that-are-really-in-use) | P1 |
| OPS-08 | A report without batch runs | Done in 0.3.1. [See below](#a-report-without-batch-runs) | – | – |
| OPS-09 | The bar at the side, in a low window | Open. Below a height of about 740 pixels, the choice of the theme and the origin of the report lie over the last views of the menu. The page itself, printing and phones are not affected | Let the bar scroll, or end the menu above it, with a test of the height | P2 |

F12, F13 and F14 are questions of their own, in the [roadmap](roadmap.md#phase-6-streaming-and-cdc-failure-lab).

### Settings that are really in use

In version 0.2.0, the lab asked Kafka Connect to save its positions every hour, the image replaced that by a minute, and
the documents said an hour. Every test passed, because [no result depended on
it](streaming.md#the-image-of-kafka-connect). That was luck, and not a property of the method: a setting can be part of a
hypothesis. It was found by comparing two images, and not by a check.

So OPS-07 is about all labs. For each setting that an experiment or a document relies on, read it from the running system,
compare it with what was asked for, keep it with the evidence, and refuse to judge a run in which it is another one:

| Where | Examples | Where the answer could come from |
|---|---|---|
| Kafka Connect | Interval for positions, time to shut down | Its log at the start. **Done**, by a live test |
| Debezium's connector | Mode of the snapshot, boundaries of transactions, tombstones | `GET /connectors/<name>/config`, and its log |
| Kafka | Partitions, retention, compaction | `describe_configs` of the broker and of each topic |
| Consumers | Automatic commits, where to begin without an offset | The log of the client, with `debug=conf` |
| PostgreSQL, for both labs | Level of the log, durability of a commit, isolation, timeouts | `pg_settings`, in the session that does the work |
| Iceberg | Version of the format, repetitions of a commit | The properties in the metadata of the table, and not in the code |
| DuckDB and dbt | Threads, size of a block | `duckdb_settings()` and `pragma database_size`, on the connection that is used |

Nothing but the first row is implemented. Which settings matter has to be decided for each hypothesis first, or the list
gets long and says little.

### A report without batch runs

Whoever followed the first steps in the notes of version 0.3.0 ran 43 experiments of the lakehouse lab. Then `report`
answered "0 runs", and the Overview "There are no runs in this report". All 43 were in the report, below *Lakehouse*.

- **Cause.** The command, the Overview and five other views took the list of batch runs for the whole report. That was right
  until there was a second lab. Every test of a report had batch runs, so none could notice.
- **The same mistake in other places.** A report of batch alone did not name the other labs. Streaming and lakehouse runs
  without a readable result disappeared without a word, so a lab in which everything had been interrupted looked like one
  that nobody had tried. Races alone looked like nothing.
- **Correction.** `report.py` counts [what there is of each lab](explorer.md#what-is-not-there), and the command and all
  pages use that.
- **Tests.** Each of the eight combinations of labs, in all views and in the terminal. No verdict, hypothesis or evidence
  was changed.

## For the external list

Which entries may be the same. Nothing is merged or renamed here. That is a decision for whoever keeps that list:

| Here | Compare with | Why |
|---|---|---|
| LH-08, LH-27 | Each other | LH-27 is the part of LH-08 that is open. If one entry is enough, keep LH-08 as done and LH-27 as open |
| LH-07, LH-13, LH-14 | Each other | The memory of a table: that it exists, who has to keep it, and when it may be shortened. Three questions, and not duplicates |
| LH-11, LH-16 | Each other | LH-16 is what LH-11 left open |
| LH-12, LH-19 | Each other | LH-19 is one possible solution for what LH-12 left open |
| LH-21, LH-22 | Entries about maintenance or a dry run, from before LH-06 | Both came from the review of F19, where they were called P1 and P2, which are not priorities |
| LH-23 | An entry for F18, or for partitions | F18 itself is done. Only partitions by time and bucket are open |
| LH-24, LH-26 | Each other, and an entry about checks on the distribution of values | All three want to notice that a value has another meaning, or is gone |
| F18 | An incident, and maybe also an entry with a number | If there is one, it can be closed |
| OPS-01 | An entry about the image of Debezium, or the infrastructure of streaming | Done |
| OPS-02, OPS-03 | Entries about reproducing old versions | |
| OPS-05 | An entry about the duration of the tests | |
| OPS-07 | Entries about evidence, versions or the environment of an experiment | It concerns all three labs, so it may be part of an existing entry |
| OPS-08, OPS-09 | Entries about the Explorer | OPS-08 is done |
