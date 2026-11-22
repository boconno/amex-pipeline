"""The one setting every asset shares: which data to use."""

from pathlib import Path

from dagster import ConfigurableResource
from pydantic import Field

from amex_pipeline import config
from amex_pipeline.errors import UserInputError


class AmexData(ConfigurableResource):
    """Sample or real data. Change `source` in the launchpad's `resources:` section."""

    source: str = Field(
        default=config.DEFAULT_SOURCE,
        description="sample (synthetic, the default) or real (your transactions in data/)",
    )
    db_path: str | None = Field(
        default=None, description="any DuckDB file; leave empty for data/<source>.duckdb"
    )

    def checked_source(self) -> str:
        if self.source not in config.SOURCES:
            raise UserInputError(f"source must be one of {config.SOURCES}")
        return self.source

    def database(self) -> Path:
        return Path(self.db_path) if self.db_path else config.DB_PATHS[self.checked_source()]

    def sync_dir(self) -> Path:
        return config.SYNC_DIRS[self.checked_source()]

    def rules_file(self) -> Path:
        return config.RULES_FILES[self.checked_source()]
