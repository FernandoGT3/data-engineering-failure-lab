# Failure Lab Explorer

The Explorer shows what past runs left behind. Dagster answers "what ran, and did it finish?". The Explorer
answers "what did consumers see, who noticed, and is it right now?".

![Two strategies in the same incident](images/explorer-compare-light.png)

The [public demo](https://fernandogt3.github.io/data-engineering-failure-lab/) is the output of `failure-lab demo`, built and published by GitHub Actions. It shows 156
recorded runs: 64 of the batch lab and the 92 of the streaming matrix. The services of the streaming lab only run while it
is being built. Nothing runs behind the pages.

## Build it

```bash
uv run failure-lab report
uv run failure-lab report --run-id <run_id> --run-id <run_id> --output reports/selected
uv run failure-lab demo
uv run failure-lab demo --streaming-dir artifacts/streaming    # after "failure-lab streaming evaluate"
```

`report` covers every run in `artifacts/`, or the ones you name, and the streaming runs in `artifacts/streaming`. `demo`
first runs every batch incident with every strategy, which takes a few minutes, and reports only those runs. With
`--streaming-dir` it adds the documented streaming experiments, and nothing else that is in that directory. It refuses if
one of the 92 is missing or did not end as documented. Both print the address of a page. Open it in a browser: it needs no
server and no network.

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
success, and is the data right? A report without streaming runs says how to make some.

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

`report.py` is the only place that interprets evidence, together with `streaming/evidence.py` for streaming runs. It repeats no verdict of the oracle and no rule of the
recovery: it copies and classifies what the runs recorded. It never opens a run's database, because another
process may be writing to it. The pages only draw.

Each data page lists the files it was made from with their SHA-256, so any figure can be traced back. The
data has its own `report_schema_version`. The Overview says which version and commit made the report, and each streaming
run which commit recorded its log, and in which run of GitHub Actions, if it was there.

The Explorer is not a source of truth. It is a copy, made at the time shown on every page.

## Why there is no framework

There are nine pages of tables and bars, and no state beyond the address. Plain HTML, CSS and JavaScript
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

All displayed text is inserted as text, never as HTML. A content security policy also keeps the pages from loading
or sending anything, or running a script that is not one of their own files.

Publish the output of `demo`, not of `report`: the demo contains a fixed selection, and your history does not.

## Tests

`tests/test_report.py` compares the report with the raw artifacts. `tests/test_explorer.py` opens the pages in
headless Chrome and compares what they show with the same artifacts. It is skipped if Chrome is not
installed, except on CI, where that is an error. The streaming views are tested with evidence of real runs that is part
of the repository.

## Limitations

- It does not update itself. Build the report again after new runs.
- Every run in the report is listed on one page. It was used with 108 runs, not with thousands.
- Tested automatically in Chrome. For version 0.1.1, the batch views were also opened by hand in WebKitGTK 2.52, at two
  sizes. Firefox was not tried.
- Error messages are part of the report. See above before you share one.
