# Contributing

Reports of results that differ from the documented ones are as welcome as code: an experiment that refutes a
hypothesis is a finding. Include the command, `result.json` and `journal.jsonl`, and read them first. They
contain synthetic data, but error messages may name directories of your machine.

```bash
uv sync --locked --extra dagster
uv run --extra dagster pytest
uv run ruff check .
uv run ruff format --check .
```

The suite takes a few minutes, because many tests kill and restart real processes. `pytest tests/test_oracle.py`
and most of the others run in seconds on their own.

The [streaming lab](docs/streaming.md#tests) is optional. Its live tests need Docker and are skipped by default. Run them
if you change anything in `src/failure_lab/streaming/`. CI always does.

- A change of behaviour comes with a test that fails without it.
- A new incident follows [the method](docs/experiments.md): hypothesis first, a healthy case, and a document
  that also says what did not work.
- Results of earlier experiments do not change without an explanation. `uv run failure-lab evaluate` must exit
  with 0.
- A new dependency needs a reason that the standard library and the existing ones cannot answer.
- No real data, no credentials, no external service. Never run the injections against anything but the lab.
- Maintainers: [how to release](docs/releasing.md).
- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/), in English.

Contributions are under the project's [Apache License 2.0](LICENSE), as its section 5 describes. Do not include
code, text or images that you may not put under it.
