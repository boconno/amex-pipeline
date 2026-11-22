"""Project paths and the sample/real data switch.

The data source is chosen with the AMEX_SOURCE environment variable ("sample" or "real").
Sample and real data use separate folders and DuckDB files so they can never mix.
"""

import os
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SAMPLE_DATA_DIR = PROJECT_ROOT / "sample_data"
DATA_DIR = PROJECT_ROOT / "data"  # git-ignored
DBT_DIR = PROJECT_ROOT / "transform"

SOURCES = ("sample", "real")
DEFAULT_SOURCE = "sample"

# Saved /transactions/sync response pages (written by the fetch step for real data).
SYNC_DIRS = {
    "sample": SAMPLE_DATA_DIR / "plaid" / "sync",
    "real": DATA_DIR / "raw" / "plaid" / "sync",
}

# The sync cursor (where the last successful fetch stopped). Real data only.
STATE_DIR = DATA_DIR / "state"

# Your merchant -> category rules. Real rules describe your spending, so they stay in data/.
RULES_FILES = {
    "sample": SAMPLE_DATA_DIR / "category_rules.csv",
    "real": DATA_DIR / "labels" / "category_rules.csv",
}

DB_PATHS = {
    "sample": DATA_DIR / "sample.duckdb",
    "real": DATA_DIR / "amex.duckdb",
}

# Throwaway sample database outside the repo, for development and CI.
TMP_SAMPLE_DB = Path(tempfile.gettempdir()) / "amex-pipeline" / "sample.duckdb"

# The database dbt reads (set by `amex-pipeline dbt`).
DB_PATH_ENV = "AMEX_DUCKDB_PATH"


def current_source() -> str:
    """Return the data source selected by AMEX_SOURCE, defaulting to sample data."""
    from amex_pipeline.errors import UserInputError

    source = os.environ.get("AMEX_SOURCE", DEFAULT_SOURCE)
    if source not in SOURCES:
        raise UserInputError(f"AMEX_SOURCE must be one of {SOURCES}")
    return source


def is_inside_data_dir(path: Path) -> bool:
    return path.resolve().is_relative_to(DATA_DIR.resolve())


def show_path(path: Path) -> str:
    """A path relative to the project when inside it, for shorter messages."""
    path = Path(path)
    resolved = path.resolve()
    if resolved.is_relative_to(PROJECT_ROOT):
        return str(resolved.relative_to(PROJECT_ROOT))
    return str(path)
