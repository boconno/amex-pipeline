"""The platform export: contract marts as Parquet, internal columns only, never restricted."""

import copy
import json
import stat
from pathlib import Path

import duckdb
import pytest
import yaml
from dagster import DagsterInstance, materialize

from amex_pipeline import config
from amex_pipeline.db import connect
from amex_pipeline.orchestration import export
from amex_pipeline.orchestration.dbt import MANIFEST
from amex_pipeline.orchestration.definitions import ALL_ASSETS
from amex_pipeline.orchestration.export import (
    EXPORTS,
    ExportError,
    exportable_columns,
    write_export,
)
from amex_pipeline.orchestration.resources import AmexData

MARTS_YML = config.DBT_DIR / "models" / "marts" / "_marts__models.yml"
INSIGHTS_CONTRACTS = Path(__file__).parents[2] / "insights" / "contracts" / "amex"


@pytest.fixture(scope="module")
def sample_db(tmp_path_factory):
    """The sample data, built once (export dir unset, so nothing exported)."""
    db = tmp_path_factory.mktemp("db") / "sample.duckdb"
    result = materialize(
        ALL_ASSETS,
        instance=DagsterInstance.ephemeral(),
        resources={"amex": AmexData(db_path=str(db))},
    )
    assert result.success
    return db


@pytest.fixture
def exported(sample_db, tmp_path):
    with connect(sample_db) as conn:
        return write_export(conn, MANIFEST, EXPORTS[0], tmp_path)


def describe(path: Path) -> list[tuple[str, str]]:
    with duckdb.connect() as con:
        return con.execute(
            f"select column_name, column_type from (describe select * from read_parquet('{path}'))"
        ).fetchall()


def test_every_contract_mart_column_has_a_sensitivity_tier():
    models = yaml.safe_load(MARTS_YML.read_text())["models"]
    contract = [m for m in models if m.get("meta", {}).get("access_tier") == "contract"]
    assert contract
    for model in contract:
        for column in model["columns"]:
            tier = column.get("meta", {}).get("sensitivity")
            assert tier in {"internal", "restricted"}, f"{model['name']}.{column['name']}"


def test_merchant_names_are_restricted():
    models = {m["name"]: m for m in yaml.safe_load(MARTS_YML.read_text())["models"]}
    columns = {c["name"]: c for c in models["fct_daily_spend_by_merchant"]["columns"]}
    assert columns["canonical_merchant"]["meta"]["sensitivity"] == "restricted"


def test_exports_only_marts_without_restricted_columns():
    assert EXPORTS == ["fct_daily_spend_by_category"]


def test_export_matches_the_contract_types_and_order(exported, sample_db):
    with connect(sample_db) as conn:
        expected = conn.execute(
            f"select column_name, data_type from information_schema.columns"
            f" where table_schema = 'marts' and table_name = '{EXPORTS[0]}'"
            f" order by ordinal_position"
        ).fetchall()
        total = conn.execute(f"select count(*) from marts.{EXPORTS[0]}").fetchone()[0]
    assert describe(exported) == expected
    with duckdb.connect() as con:
        rows = con.execute(
            f"select spend_date, category from read_parquet('{exported}')"
        ).fetchall()
    assert len(rows) == total and rows == sorted(rows)


def test_written_atomically_and_group_readable(exported, tmp_path):
    assert exported == tmp_path / "fct_daily_spend_by_category.parquet"
    assert stat.S_IMODE(exported.stat().st_mode) == 0o640
    assert not list(tmp_path.glob("*.tmp"))


def test_matches_the_insights_contract_copy(exported):
    """Cross-check with the platform's vendored contract, when insights sits next to this repo."""
    contract_file = INSIGHTS_CONTRACTS / "fct_daily_spend_by_category.json"
    if not contract_file.is_file():
        pytest.skip("no insights checkout")
    contract = json.loads(contract_file.read_text())
    assert describe(exported) == [(c["name"], c["type"].upper()) for c in contract["columns"]]


def test_a_restricted_column_is_left_out():
    manifest = copy.deepcopy(MANIFEST)
    node = export._model(manifest, EXPORTS[0])
    node["columns"]["category_group"]["meta"]["sensitivity"] = "restricted"
    assert "category_group" not in exportable_columns(manifest, EXPORTS[0])


def test_an_untagged_column_stops_the_export():
    manifest = copy.deepcopy(MANIFEST)
    node = export._model(manifest, EXPORTS[0])
    node["columns"]["net_spend"]["meta"].pop("sensitivity")
    with pytest.raises(ExportError, match="net_spend"):
        exportable_columns(manifest, EXPORTS[0])


def test_a_mart_without_an_enforced_contract_is_refused():
    manifest = copy.deepcopy(MANIFEST)
    export._model(manifest, EXPORTS[0])["config"]["contract"]["enforced"] = False
    with pytest.raises(ExportError, match="contract"):
        exportable_columns(manifest, EXPORTS[0])


def test_asset_skips_without_a_folder(sample_db, monkeypatch, tmp_path):
    monkeypatch.delenv(export.EXPORT_DIR_ENV, raising=False)
    _run_export(sample_db)
    assert not list(tmp_path.iterdir())
    monkeypatch.setenv(export.EXPORT_DIR_ENV, str(tmp_path / "missing"))
    _run_export(sample_db)
    assert not (tmp_path / "missing").exists()


def test_asset_writes_when_the_folder_exists(sample_db, monkeypatch, tmp_path):
    monkeypatch.setenv(export.EXPORT_DIR_ENV, str(tmp_path))
    _run_export(sample_db)
    assert (tmp_path / "fct_daily_spend_by_category.parquet").is_file()


def _run_export(db: Path):
    result = materialize(
        [export.platform_export],
        instance=DagsterInstance.ephemeral(),
        resources={"amex": AmexData(db_path=str(db))},
    )
    assert result.success
    return result
