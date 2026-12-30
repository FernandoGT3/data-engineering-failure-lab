# Failure Lab Explorer

The Explorer shows what past runs left behind. Dagster answers "what ran, and did it finish?". The Explorer
answers "what did consumers see, who noticed, and is it right now?".

![Two strategies in the same incident](images/explorer-compare-light.png)

The [public demo](https://fernandogt3.github.io/data-engineering-failure-lab/) is the output of `failure-lab demo`,
built and published by GitHub Actions. It shows 570 recorded runs of version 0.3.1:

| Lab | Runs | Beside them, and not counted |
|---|---|---|
| Batch | 60 of the main matrix, and 4 with other data | – |
| Streaming | 92 | – |
| Lakehouse | 98 of the main matrix, and 316 trials | The same with another catalog (371), and 27 races |

The services only run while it is being built. Nothing runs behind the pages.

## Build it

```bash
uv run failure-lab report
uv run failure-lab report --run-id <run_id> --run-id <run_id> --output reports/selected
uv run failure-lab demo
uv run failure-lab demo --streaming-dir artifacts/streaming    # after "failure-lab streaming evaluate"
uv run failure-lab demo --lakehouse-dir artifacts/lakehouse    # after "failure-lab lakehouse evaluate" and "trial all"
uv run failure-lab check-demo reports/demo                     # is it all that the public one has to have?
```

`report` covers every run in `artifacts/`, or the ones you name, the streaming runs in `artifacts/streaming`, and the
lakehouse runs in `artifacts/lakehouse`. `demo` first runs every batch incident with every strategy, which takes a few
minutes, and reports only those runs. With `--streaming-dir` it adds the documented streaming experiments, and nothing
else that is in that directory. It refuses if one of the 92 is missing or did not end as documented. `--lakehouse-dir`
does the same with the 414 documented runs of the lakehouse lab. The public demo has [both, and the
races](releasing.md#3-publish-the-demo).

Both commands print what the report has of each lab, and the address of a page. Open it in a browser: it needs no server
and no network. This is what somebody sees who has only tried the lakehouse lab:

```text
batch      no runs
streaming  no runs
lakehouse  43 runs with a result
open file:///…/reports/explorer/index.html
```

## What is not there

The three labs do not depend on each other. A report may have one of them, two, all or none, and each view only speaks for
its own lab. These are different things, and are shown as such:

| | Batch | Streaming | Lakehouse |
|---|---|---|---|
| **No run of this lab** | "Nothing of it is in this report" in the Overview. Its views say how to make some, and where the other runs are | The same | The same. Races alone are shown as races |
| **No run at all** | "There are no runs in this report", with the first steps of each lab | The same | The same |
| **A run without a result** | Listed as running, waiting, interrupted, failed or unreadable, and not judged | Counted: it is still running, was interrupted, or failed | The same |
| **A result that cannot be read** | Listed as unreadable | Counted: it is damaged, or from another version of the lab | The same |
| **A result that says that it is incomplete** | Batches that are late or missing, or deliveries that were withheld | "Stopped short and said so" (`unproven`) | Words of each question, such as `undecided`, `stuck` or `deferred`. A population names how many of its runs are not there |
| **A wrong result** | "Ended up wrong or incomplete" | "Wrong at the end, while it reported success" | `wrong`, or `broken` |
| **A right result** | "Correct at every moment", or only at the end | "Right at the end", with or without states that never existed | `right`, or `accepted` |

`report.py` counts once what there is of each lab. The command and all pages use that. The numbers of different labs are
never added up, and there is no rate over all of them: the labs ask different questions, and many experiments are meant
to go wrong.

## Views

| View | Question |
|---|---|
| Overview | How did all of it end, and where should I begin? |
| Incidents | What is this incident, and which experiments are about it? |
| Compare | What did each strategy do with the same data and the same fault? |
| Timeline | What happened, in which attempt, and how well is each moment known? |
| Data state | Which rows are missing, unexpected, repeated or wrong? |
| Detection | Which check would have noticed, and when? |
| Runs | Everything, with filters by incident, strategy, status, date, volume and more |

The runs of the optional [streaming lab](streaming.md) have two views of their own:

| View | Question |
|---|---|
| Outcomes | Which strategies were right, which said that they were not, and who noticed the others? |
| One run | How far did each attempt read, write and confirm, what did readers see, and what differs from PostgreSQL? |

![Outcomes of the streaming runs](images/explorer-streaming.png)

`One run` begins with three questions that are easily taken for one: is anything left to read, does the consumer report
success, and is the data right?

The [lakehouse lab](lakehouse.md) has two views as well:

| View | Question |
|---|---|
| Outcomes | What was asked, what came of it, which hypotheses were refuted, and what did nobody compare? |
| One run | How did the table get into its state, who did what, and does a second reader agree? |

![The history of a table that went back, with a decision](images/explorer-lineage.png)

`One run` draws the history of the table. Each column is a commit, and a line leads from a snapshot to the one that was
built on it:

| Sign | A snapshot |
|---|---|
| Filled | In the history of the current one, which has a ring |
| Hollow | Not in it: taken back, or overtaken |
| Diamond | Never current. A commit added it together with a later one, and no reader could see it |
| Dashed | Expired. Only older versions of the metadata still know it, and nothing is said about its files |

Below that is what readers got after each commit, with an arrow if the table went back, and what else has changed:
columns, partitions, or snapshots that were expired. The same is there as a table. Then follow the columns by their
number in each schema, the decisions that were written down with a rollback, the files by what still refers to them, and
the steps of each process in the order of the clock.

![The trials about columns and partitions](images/explorer-lakehouse-outcomes.png)

Filters are part of the address, so any selection can be bookmarked.

On a narrow screen, wide tables turn into blocks:

![Four views on a phone](images/explorer-mobile.png)

## How to read it

| Sign | A state that consumers saw |
|---|---|
| `=` | Correct and current |
| `−2` | Correct, but two deliveries old |
| `≠` | Wrong: it was never the right state at any moment |
| `?` | Not evaluated |

The Overview has one row for each case. If a strategy has no result there, it says why:

| Text | Meaning |
|---|---|
| `n/a` | This strategy is not part of the comparison |
| `not run` | It is, but there is no run of it in this table |
| `unclear` | The configuration of a damaged run cannot be read, so its case is unknown |

- **Cases have a fixed order:** by incident, variant, data and strategy. When they ran does not matter, except in the
  lists of runs, which begin with the newest.
- **Populations are never added up.** The Overview has one line for each: main matrices, trials, complementary runs with
  other data or another strategy, and exploratory races. They ask different questions, so there is no rate over all of
  them. The word *trial* means a case that asks one question, with expectations of its own.
- **What is missing is named.** A laboratory without runs says so, a population says how many of its runs are missing, a
  cell says `not run`, and a table that no second reader could compare says *not compared*, with the reason. None of
  these is drawn like a success.
- **Problems of an experiment come first.** If a fault did not take place, or two readers disagree where nobody had
  asked for it, the page says that the outcome proves nothing.
- **The main matrix and additional cases are counted separately.** A run belongs to the matrix if
  `failure-lab evaluate` made it. [Why that matters](evaluation.md#which-runs-are-counted).
- **A confirmed hypothesis is not correct data,** so the Overview counts both.
- **A half circle in Detection means too late:** the alert or test only reacted after the correction.
- **A run without a result is never counted as a success.** Waiting, running, interrupted and unreadable runs
  are shown with what is known about them, as a snapshot.
- **Runs that differ in more than the strategy are marked as not comparable,** and their revenue is not
  drawn in one chart.
- **Timelines are reconstructed.** The end of a step was recorded when it happened. Its start is inferred
  from the entry before it. If a process died, the hatched part is the time between its last sign of life
  and the moment somebody noticed.
- **A pruned run keeps its verdict.** The views say which tables are gone.

## Where the numbers come from

```mermaid
flowchart LR
    R[result.json<br/>progress.json<br/>journal.jsonl] --> P[report.py] --> D[data/*.js<br/>data/*.json] --> V[HTML, CSS and JavaScript]
```

`report.py` is the only place that interprets evidence, together with `streaming/evidence.py` and
`lakehouse/evidence.py` for the other labs. It repeats no verdict of the oracle and no rule of the recovery: it copies
and classifies what the runs recorded. It never opens a run's database, because another process may be writing to it.
The pages only draw.

Each data page lists the files it was made from with their SHA-256, so any figure can be traced back. The
data has its own `report_schema_version`. The Overview says which version and commit made the report, and each streaming
run which commit recorded its log, and in which run of GitHub Actions, if it was there.

The Explorer is not a source of truth. It is a copy, made at the time shown on every page.

## Why there is no framework

There are eleven pages of tables and bars, one drawing, and no state beyond the address. Plain HTML, CSS and JavaScript
need no build step and no dependency to keep up to date. The data is loaded as scripts because browsers do
not let a page opened from disk fetch files.

## Before you share a report

```bash
uv run failure-lab check-export reports/explorer
```

The report leaves out directories of users and temporary files. This command then looks at the generated files
without trusting that: for paths, the names of the user and the machine, email addresses, tokens, private keys, the
values of environment variables that sound secret, links, and unexpected types of files. It names the file and the
kind of problem, not the value. It cannot recognize everything, so it does not replace reading.

`SHA256SUMS` lists every file of the site. `sha256sum -c SHA256SUMS`, in its directory, finds what was damaged or changed
later. `failure-lab fetch-demo <address> <directory>` downloads a published site by that list, and compares.

All displayed text is inserted as text, never as HTML. A content security policy also keeps the pages from loading
or sending anything, or running a script that is not one of their own files.

Publish the output of `demo`, not of `report`: the demo contains a fixed selection, and your history does not.

## Tests

`tests/test_report.py` compares the report with the raw artifacts. `tests/test_explorer.py` opens the pages in headless
Chrome and compares what they show with the same artifacts. It is skipped if Chrome is not installed, except on CI,
where that is an error. The streaming and lakehouse views are tested with evidence of real runs that is part of the
repository, without their tables. `tests/test_lakehouse_evidence.py` also damages, removes and changes that evidence.
All views are opened for each of the eight combinations of labs that a report can have.

## Limitations

- It does not update itself. Build the report again after new runs.
- Every run in the report is listed on one page. It was used with about 800 runs of the three labs, not with many
  thousands.
- The description of a lakehouse table is made at the end of its experiment. Runs from before phase 7C have none, and
  the page says so.
- Tested automatically in Chrome. For version 0.3.0, all 732 addresses that the pages of the demo link to were also
  opened by a script, in Chrome 159 and in WebKitGTK 2.52, at the size of a desktop, a tablet and a phone. That found two
  views that were wider than a phone. Firefox was not tried.
- Of repeated streaming and lakehouse runs, only the last one is shown. `lakehouse storm` leaves no evidence that is shown.
- Error messages are part of the report. See above before you share one.
