"""DuckDB connection helper."""

from pathlib import Path

import duckdb

from amex_pipeline.errors import UserInputError


def connect(db_path: Path, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """Open the DuckDB file at db_path, creating its folder if needed."""
    if not read_only:
        db_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        return duckdb.connect(str(db_path), read_only=read_only)
    except duckdb.IOException as err:
        if "lock" in str(err).lower():
            raise UserInputError(
                "the database is open in another program",
                hint="close other DuckDB sessions (e.g. a Python shell) and try again",
            ) from err
        raise
