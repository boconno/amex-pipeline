"""Export contract marts as Parquet for the data platform (insights ADR 003).

After each successful build, each mart in EXPORTS is written to
<AMEX_EXPORT_DIR>/<mart>.parquet: only columns tagged `sensitivity: internal` in the
mart's dbt `meta` (a `restricted` column is never exported, and an untagged column stops
the export), ordered by the mart's grain, written atomically at mode 0640. On the Pi the
folder is /var/lib/platform-export/amex (setgid group `platform-export`), read by the
platform's metrics API.

Only the grain mart is exported: weekly, monthly and summary figures are rollups the
semantic layer computes. The merchant mart has a restricted column and isn't exported.

Nothing is written unless AMEX_EXPORT_DIR is set and the folder exists (the platform's
setup creates it). Once it exists, a failed export fails the run, so a stale handoff is
visible in pipeline-monitor instead of silent.
"""

import os
from pathlib import Path

from dagster import AssetExecutionContext, AssetKey, MaterializeResult, asset

from amex_pipeline.db import connect
from amex_pipeline.errors import PipelineError
from amex_pipeline.orchestration.assets import safe_errors
from amex_pipeline.orchestration.dbt import MANIFEST
from amex_pipeline.orchestration.resources import AmexData

EXPORT_DIR_ENV = "AMEX_EXPORT_DIR"
EXPORTS = ["fct_daily_spend_by_category"]
TIERS = {"internal", "restricted"}


class ExportError(PipelineError):
    """The platform export couldn't be written (details by name only)."""


def _model(manifest: dict, mart: str) -> dict:
    for node in manifest["nodes"].values():
        if node.get("resource_type") == "model" and node["name"] == mart:
            return node
    raise ExportError(f"{mart} isn't in the dbt manifest")


def exportable_columns(manifest: dict, mart: str) -> list[str]:
    """The mart's internal columns in contract order; refuses an untagged column."""
    model = _model(manifest, mart)
    if not model.get("config", {}).get("contract", {}).get("enforced"):
        raise ExportError(f"{mart} has no enforced contract")
    columns = []
    for name, column in model["columns"].items():
        tier = column.get("meta", {}).get("sensitivity")
        if tier not in TIERS:
            raise ExportError(f"{mart}.{name} has no sensitivity tier")
        if tier == "internal":
            columns.append(name)
    return columns


def write_export(conn, manifest: dict, mart: str, directory: Path) -> Path:
    model = _model(manifest, mart)
    columns = ", ".join(exportable_columns(manifest, mart))
    order = ", ".join(model.get("meta", {}).get("grain", [])) or "1"
    path = directory / f"{mart}.parquet"
    tmp = directory / f"{mart}.parquet.tmp"
    conn.execute(
        f"copy (select {columns} from marts.{mart} order by {order}) to '{tmp}' (format parquet)"
    )
    fd = os.open(tmp, os.O_RDONLY | os.O_NOFOLLOW)
    try:
        os.fchmod(fd, 0o640)  # the services run with UMask=0077; the group reads it
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    return path


def export_dir() -> Path | None:
    value = os.environ.get(EXPORT_DIR_ENV)
    return Path(value) if value else None


@asset(
    key="platform_export",
    group_name="platform",
    deps=[AssetKey(mart) for mart in EXPORTS],
    description=(
        "Contract marts as Parquet for the data platform (internal columns only). "
        "Written only where AMEX_EXPORT_DIR is set and exists."
    ),
)
def platform_export(context: AssetExecutionContext, amex: AmexData) -> MaterializeResult:
    directory = export_dir()
    if directory is None or not directory.is_dir():
        context.log.info("no platform export folder: nothing exported")
        return MaterializeResult(metadata={"written": False})
    # Same connection settings as the other steps (see summary.py); only a select runs.
    with safe_errors(), connect(amex.database()) as conn:
        written = [write_export(conn, MANIFEST, mart, directory).name for mart in EXPORTS]
    context.log.info("exported %d marts for the platform", len(written))
    return MaterializeResult(metadata={"written": True, "marts": len(written)})
