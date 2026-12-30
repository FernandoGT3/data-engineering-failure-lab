# Dependencies and licenses

The project's own code, documentation and synthetic data are under the [Apache License 2.0](../LICENSE).

Dependencies are not part of this repository. `uv` downloads them from PyPI, and each keeps its own license.

| Direct dependency | Used for | License |
|---|---|---|
| dbt Core, dbt-duckdb | Transformations and their tests | Apache-2.0 |
| DuckDB | Storage and queries | MIT |
| Dagster, Dagster webserver (optional) | Orchestration | Apache-2.0 |
| confluent-kafka (optional) | [Streaming lab](streaming.md): Kafka client | Apache-2.0 |
| psycopg, with its binary package (optional) | Streaming and lakehouse labs: PostgreSQL client | LGPL-3.0 |
| PyIceberg (optional) | [Lakehouse lab](lakehouse.md): Iceberg tables | Apache-2.0 |
| PyArrow (optional) | Lakehouse lab: Parquet files | Apache-2.0 |
| SQLAlchemy (optional) | Lakehouse lab: the catalog of PyIceberg | MIT |
| pytest, pytest-xdist, Ruff (development) | Tests and style | MIT |
| opentelemetry-proto (development) | Checks the format of traces | Apache-2.0 |

`uv.lock` also pins what these need: 129 packages in total. Their metadata was reviewed for version 0.1.0, and again when the
streaming and the lakehouse lab were added:

- Almost all are under MIT, BSD, Apache-2.0 or PSF licenses.
- `certifi`, `pathspec` and parts of `tqdm` are under MPL-2.0. It applies to changed copies of their files, and
  there are none here.
- `text-unidecode`, needed by dbt, offers the Artistic License or the GPL.

- `psycopg` is under the LGPL. It is installed from PyPI, used through its interface and not changed.

The lakehouse lab uses the image of PostgreSQL that the streaming lab uses.

The streaming lab also downloads two container images: PostgreSQL (PostgreSQL License) and Apache Kafka (Apache-2.0).
They contain other software under other licenses, such as an operating system and Java. From the second one and
Debezium's connector for PostgreSQL (Apache-2.0, from Maven Central), it [builds a third](streaming.md#the-image-of-kafka-connect)
on your machine. The archive of the connector has its license and notices, and three libraries: the JDBC driver of
PostgreSQL (BSD-2-Clause), Protocol Buffers (BSD-3-Clause) and `sketches-java` (Apache-2.0). The project refers to all of
them by hash, and does not redistribute them.

This matters to anyone who redistributes an environment with these packages in it, such as a container image. The
project does not do that. This is a review of metadata, not legal advice.

## Third-party material in the repository

- **Code:** none. The Explorer uses no library, font or icon of others.
- **Images:** `docs/images/dagster-*.jpg` show the user interface of Dagster, to document how the lab behaves in it.
  The interface and its name belong to their authors, and the project's license does not cover them.
- **Workflows:** they refer to GitHub Actions by commit, and contain no copy of them.

There is no `NOTICE` file, because nothing that would require one is redistributed here.

## Known vulnerabilities

CI runs `uv audit` on everything that `uv.lock` can install. On 2026-12-30 it reported none.
