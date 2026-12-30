# F17: Snapshot rollback and time travel

**Mechanisms studied:** what else is undone when a table goes back, what a table knows about its own past, the identity
of an operation that was reverted, consumers that have seen what was taken back

Part of the optional [lakehouse lab](../lakehouse.md).

## Context

A wrong operation was published. Iceberg keeps the older snapshots, so the table can go back in one commit. The
documentation shows it as one line of code. The line is right, and it answers one question of four:

| | Who can answer it |
|---|---|
| What are the rows now? | The table |
| Which operations have to be done again, and which must not come back? | Only the business. The table does not know why it went back |
| What did readers see last Tuesday? | The table, if it is asked in the right way, and if nothing was cleaned up |
| Who has already acted on the rows that are gone? | Nobody in the table |

## Hypotheses

Committed in [`history.py`](../../src/failure_lab/lakehouse/history.py) before there was any code for them (`68aa4b5`),
with an expected result for each of 58 combinations. They rest on the source of PyIceberg 0.12, not on earlier runs.
In short:

1. No strategy that finds "done" in the snapshots or in the lineage can be right after every rollback, because the right
   answer depends on what the rollback was meant for.
2. Only a decision that is written down, in the same commit as the rollback, can separate "again" from "never".
3. A writer from before the rollback that wakes up afterwards publishes the operation that was withdrawn. The current
   snapshot is again the one that it knows. **Refuted.**
4. The history of a table is wrong about moments inside a commit, about snapshots that have been expired, and about
   commits that took place later than they were prepared.
5. A consumer that applies what is new never notices that something was taken back.

## Strategies

All writers work like [`conditional`](F16-concurrent-writers.md#strategies), and differ in where they look for what is
done:

| | An operation is done if |
|---|---|
| `any-snapshot` | Any snapshot in the metadata has its name |
| `lineage` | The current snapshot or one of its ancestors has it. This is `conditional` |
| `carried` | The current snapshot says that its producer has come this far. Each snapshot repeats that |
| `ledger` | The table has a property for it, set in the same commit as its rows |
| `decided` | The same, and a rollback has to say about each operation that it takes back: `again` or `dropped` |

`decided` separates three things that the others mix: which operation it is, where it was published, and what is to
happen with it after it was reverted. Its [rollback](../../src/failure_lab/lakehouse/recovery.py) is one commit with
three parts: the table goes back, the decisions are noted, and an empty snapshot is added as a mark. Without a decision
for each operation it refuses.

## Reproduce

```bash
uv run --extra lakehouse failure-lab lakehouse trial F17
uv run --extra lakehouse failure-lab lakehouse trial resent --case one-was-wrong
uv run --extra lakehouse failure-lab lakehouse trial asked --catalog sqlite       # without Docker
```

## Results

### Everything is sent again

Operations 1 to 8 are done. Number 6 was wrong, and the table goes back to 5. Then the producer sends all eight again,
as producers do after an incident. Seed 42, 12 orders:

| What the rollback was meant for | `any-snapshot` | `lineage` | `carried` | `ledger` | `decided` |
|---|---|---|---|---|---|
| Drop 6, do 7 and 8 again | **wrong** | **wrong** | **wrong** | **wrong** | right |
| Something else was repaired. Do 6 to 8 again | **wrong** | right | right | **wrong** | right |
| 6 to 8 are withdrawn for good | right | **wrong** | **wrong** | right | right |
| Nobody has said it | **wrong** | **wrong** | **wrong** | **wrong** | undecided |
| 6 is withdrawn, and an old attempt at it wakes up | failed | failed | failed | failed | right |

*Undecided* means that the writer says that it cannot know, changes nothing, and ends with exit code 6. *Failed* means
that it ended with an error and changed nothing.

- **In the usual case, all four automatic memories were wrong, in two opposite ways.** `lineage` and `carried` forget
  what was taken back, and publish the wrong operation again: 34 rows instead of 28. `any-snapshot` and `ledger`
  remember it as done, and the two good operations are never repeated: 22 rows. Every writer reported success.
- **Never done, and done and reverted, look the same to `lineage`.** That is no mistake. Its question is whether the
  rows are in the table, and they are not. The question after a rollback is another one.
- **`conditional`, which was right in all cases of F15 and F16, was wrong here.** It protects against repeating what is
  there. It does not protect against repeating what somebody wanted to be gone.
- **Repeating is right or wrong only in relation to a decision.** The three first rows are the same table with the same
  history. `decided` is not cleverer than the others. It is told more, and it stops if it is not told.

### The hypothesis that was wrong

`hung-writer` was meant to show a classic trap. A writer plans on top of snapshot 5 and hangs. Another process publishes
number 6, and it is taken back. Now 5 is current again, and the comparison of snapshots that [protected
`conditional`](F16-concurrent-writers.md) finds nothing. So the old attempt should have been accepted, with all four
memories.

It was refused. A table also numbers its snapshots, and the number does not go back with a rollback. The attempt came
with a number that had been used, and PyIceberg said `Cannot add snapshot with sequence number 7 older than last
sequence number 7`.

- **The protection is real, and nobody had asked for it.** The prediction had read the comparison of snapshots, and not
  this one.
- It depends on the version of the format. PyIceberg 0.12 makes this check for version 2, the default. A table in
  version 1 has no such numbers, and there [a test](../../tests/test_lakehouse_recovery.py) shows the withdrawn
  operation being published again.
- It is a `ValueError`, not a conflict. Neither PyIceberg nor these writers plan again, so the process ends with
  something that looks like a mistake in the program. The mark of `decided` turns it into an ordinary conflict.

The original prediction is still in `history.py`, with what happens instead next to it.

### Asked about the past

| The question is about a moment | By timestamp | By lineage | By version |
|---|---|---|---|
| Between two operations | right | right | right |
| Between the two snapshots of one commit | **wrong** | **wrong** | right |
| While the wrong publication was current | right | **wrong** | right |
| After the table had gone back | right | right | right |
| Whose snapshot has been expired | **wrong** | undecided | right |
| The same, and the files were deleted | **wrong** | undecided | undecided |
| When a snapshot was ready, but not committed yet | **wrong** | **wrong** | **wrong** |

*By timestamp* is `snapshot_as_of_timestamp`. *By lineage* is the rule behind `rollback_to_timestamp`. *By version*
looks for the version of the metadata that was the newest one, and takes its current snapshot.

- **A snapshot in the history is no proof that it was ever current.** PyIceberg writes both snapshots of a change into
  the history. A reader of the past gets a state in which orders are missing that were never missing for anybody. Worse,
  `rollback_to_snapshot` accepts such a snapshot, though its documentation speaks of one that used to be current. That
  [publishes](../../tests/test_lakehouse_recovery.py) half of an operation. **Take the target of a rollback from what
  the catalog has confirmed, or from the log of versions.**
- **After an expiry, the wrong answer comes without a warning.** PyIceberg removes the entry of the expired snapshot
  from the history. The one before it then seems to have been current for longer. The answer had the right number of
  rows, and the payments of the last operation were missing.
- **No strategy knew when a snapshot was really published.** The time of a snapshot is taken when it is prepared. In
  `published-late`, the writer hung between that and its commit. The table claims that everybody could see rows that
  nobody could see. Only a clock outside of the writer could tell, for example a column that the catalog fills in.

### Somebody has already seen it

A consumer has read operations 6 to 8 and has told others about 12 new orders. Then the table goes back, and number 9
is added.

| The consumer | After a rollback | The same, and the old snapshots are gone | No rollback, but its last snapshot is gone |
|---|---|---|---|
| Applies each snapshot that is newer | **wrong**, 12 orders too many | **wrong** | **wrong** |
| Asks whether its last snapshot is an ancestor | right | undecided | undecided |
| Compares the whole table with its copy | right | right | right |

- **A rollback does not take anything back outside of the table.** The 12 messages were sent, whatever the consumer did
  next. Those that noticed could correct them. The first one did not notice, and still has the orders.
- Readers that hold a snapshot are not disturbed by a rollback. They finish with what they began.

## Learnings

- **Decide first, then go back, and write the decision into the same commit.** A decision in a ticket is not seen by the
  writer that is started again at night.
- **"Is it in the table?" and "was it done?" are two questions.** A strategy for retries answers the first one.
- **Keep the producer stopped until the decision is there**, or give it a strategy that stops by itself.
- **Consumers need to know a rollback from an append.** The parent of a snapshot tells them, as long as nobody expires
  it.
- **A table is a poor witness of its own past.** If it matters what was visible when, note it where the commit is
  accepted.

## Limitations

- One producer, whose operations have an order. With several, the mark of `carried` needs one value for each of them.
- `decided` is a tool of this lab with 60 lines, not a feature of Iceberg. Whoever uses the rollback of PyIceberg goes
  past it. The writer then notices, and stops.
- Up to phase 7B, the mark that `decided` leaves did not repeat the mark of `carried`, so a later expiry could take that
  memory away. It repeats it now, or moves it back, and refuses [what such a mark cannot
  say](../lakehouse.md#the-memory-of-a-table). No result above changed.
- The entries of `ledger` and `decided` are never removed. Each one adds about 100 bytes to every version of the
  metadata.
- Whether other engines write intermediate snapshots into the history, and how they treat it after an expiry, was not
  tested. What is said here is about PyIceberg 0.12.0 and version 2 of the format.
- Rolling back while other writers are at work was only tested in one way: PyIceberg refuses the rollback, and does not
  repeat it.
