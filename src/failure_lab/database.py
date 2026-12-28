"""The one way to open an experiment's database.

DuckDB rejects two connections to the same file with different settings in one process, so these
must match ``config_options`` in ``dbt_project/profiles.yml``.
"""

from pathlib import Path

import duckdb

# The data is tiny. One thread per core only makes concurrent experiments compete for the CPU.
CONFIG = {"threads": "1"}


def connect(database: Path) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(database), config=CONFIG)
