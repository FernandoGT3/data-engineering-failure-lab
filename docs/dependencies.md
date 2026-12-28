# Dependencies and licenses

The project's own code, documentation and synthetic data are under the [Apache License 2.0](../LICENSE).

Dependencies are not part of this repository. `uv` downloads them from PyPI, and each keeps its own license.

| Direct dependency | Used for | License |
|---|---|---|
| dbt Core, dbt-duckdb | Transformations and their tests | Apache-2.0 |
| DuckDB | Storage and queries | MIT |
| Dagster, Dagster webserver (optional) | Orchestration | Apache-2.0 |
| pytest, pytest-xdist, Ruff (development) | Tests and style | MIT |
| opentelemetry-proto (development) | Checks the format of traces | Apache-2.0 |

`uv.lock` also pins what these need: 117 packages in total. Their metadata was reviewed for version 0.1.0:

- Almost all are under MIT, BSD, Apache-2.0 or PSF licenses.
- `certifi`, `pathspec` and parts of `tqdm` are under MPL-2.0. It applies to changed copies of their files, and
  there are none here.
- `text-unidecode`, needed by dbt, offers the Artistic License or the GPL.

This matters to anyone who redistributes an environment with these packages in it, such as a container image. The
project does not do that. This is a review of metadata, not legal advice.

## Third-party material in the repository

- **Code:** none. The Explorer uses no library, font or icon of others.
- **Images:** `docs/images/dagster-*.jpg` show the user interface of Dagster, to document how the lab behaves in it.
  The interface and its name belong to their authors, and the project's license does not cover them.
- **Workflows:** they refer to GitHub Actions by commit, and contain no copy of them.

There is no `NOTICE` file, because nothing that would require one is redistributed here.

## Known vulnerabilities

CI runs `uv audit` on everything that `uv.lock` can install. On 2026-12-28 it reported none.
