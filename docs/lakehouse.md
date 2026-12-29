# Lakehouse reliability lab

Optional and experimental, in development for version 0.3.0. The question is the one of the
[roadmap](roadmap.md): which guarantees does a table format give, and which does it only seem to give?

```
Workload → writer → data files → Iceberg metadata → catalog → snapshot → reader → validation
```

## Technologies

Chosen on 2026-12-30, from the official documentation, the source of the library, and small trials.

| Question | Decision | Why |
|---|---|---|
| Implementation of Iceberg | [PyIceberg](https://py.iceberg.apache.org/) 0.12.0 | Writes real tables from Python, without a JVM: appends, overwrites, deletes, upserts, time travel. [New in 0.12.0](https://github.com/apache/iceberg-python/pull/3320): it repeats refused commits, and checks for conflicts, by itself. The version is held for that reason |
| Files | Parquet through PyArrow 27, in a local directory | The experiments are about which files belong to a snapshot, not about where they are |
| Catalog | SQL, in PostgreSQL 17.12. SQLite for tests and for use without Docker | A commit is one conditional `UPDATE` in the catalog. PyIceberg's documentation calls SQLite ["not built for concurrency"](https://py.iceberg.apache.org/configuration/#sql-catalog) and for development only. PostgreSQL also has a connection that can break |
| A second reader | DuckDB, which the lab has already | It reads the Parquet files that a snapshot refers to, so that not everything rests on the library under test |

PostgreSQL uses the image that the streaming lab has pinned already, in a project of its own. With SQLite, everything runs
in one directory.

Not used, because no question of this phase needs it:

| | What it would add | When it would be needed |
|---|---|---|
| S3-compatible storage | Failures between the lab and the storage. Iceberg does not rely on listing or renaming there | Losing files in transit, or conditional writes as a catalog |
| REST catalog | A server that commits, and that may say "I do not know" by itself | Comparing catalogs. `reply-lost` has the same doubt with PostgreSQL |
| Spark | Merge-on-read, compaction, and a second implementation that writes | F18 and F19, perhaps |
| Flink | Commits that are tied to checkpoints of a stream | Joining this lab with the streaming lab |
| DuckDB's `iceberg` extension | A reader of the metadata that is not PyIceberg | It is downloaded at run time, outside of `uv.lock` |

What PyIceberg 0.12 does not do matters as well: it writes no delete files. An update or a delete rewrites the data
files that it touches (copy-on-write).
