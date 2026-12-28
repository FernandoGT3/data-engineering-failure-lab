# Contributing

The project has no license yet, so contributions cannot be accepted for now. This is how it is developed.

```bash
uv sync --locked --extra dagster
uv run --extra dagster pytest
uv run ruff check .
uv run ruff format --check .
```

The suite takes a few minutes, because many tests kill and restart real processes. `pytest tests/test_oracle.py`
and most of the others run in seconds on their own.

- A change of behaviour comes with a test that fails without it.
- A new incident follows [the method](docs/experiments.md): hypothesis first, a healthy case, and a document
  that also says what did not work.
- Results of earlier experiments do not change without an explanation. `uv run failure-lab evaluate` must exit
  with 0.
- A new dependency needs a reason that the standard library and the existing ones cannot answer.
- No real data, no credentials, no external service.
- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/), in English.
