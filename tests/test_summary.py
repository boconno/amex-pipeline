"""The pipeline-monitor summary: chart totals only, in the contract's shape, never a record."""

import json
import stat
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import pytest
from dagster import AssetSelection, DagsterInstance, materialize

from amex_pipeline.db import connect
from amex_pipeline.orchestration import summary
from amex_pipeline.orchestration.definitions import ALL_ASSETS
from amex_pipeline.orchestration.resources import AmexData
from amex_pipeline.orchestration.summary import (
    KEY_RE,
    _point,
    build_summary,
    pipeline_monitor_summary,
    write_summary,
)

NOW = datetime(2026, 1, 10, 18, 5, tzinfo=UTC)
MONITOR_SUMMARY = Path(__file__).parents[2] / "pipeline-monitor/src/pipeline_monitor/summary.py"


@pytest.fixture(scope="module")
def sample_db(tmp_path_factory):
    """The sample data, built once: load, dbt build (summary dir unset, so not written)."""
    db = tmp_path_factory.mktemp("db") / "sample.duckdb"
    result = materialize(
        ALL_ASSETS,
        instance=DagsterInstance.ephemeral(),
        resources={"amex": AmexData(db_path=str(db))},
    )
    assert result.success
    return db


@pytest.fixture
def doc(sample_db):
    with connect(sample_db) as conn:
        built, dropped = build_summary(conn, NOW)
    assert dropped == 0
    return built


def test_shape(doc):
    assert set(doc) == {"schema_version", "pipeline", "updated_at", "series"}
    assert doc["pipeline"] == "amex" and doc["updated_at"] == NOW.isoformat()
    by_name = {s["name"]: s for s in doc["series"]}
    assert list(by_name) == ["daily_spend_by_category", "weekly_spend_by_category", "monthly_spend"]
    assert [s["grain"] for s in doc["series"]] == ["day", "week", "month"]
    assert all(s["unit"] == "usd" and s["points"] for s in doc["series"])


def test_points_are_category_totals_only(doc, sample_db):
    with connect(sample_db) as conn:
        categories = {
            r[0] for r in conn.execute("select category from reference.spend_categories").fetchall()
        }
        merchants = {
            r[0].lower()
            for r in conn.execute(
                "select distinct merchant_name from marts.fct_transactions "
                "where merchant_name is not null"
            ).fetchall()
        }
    for s in doc["series"]:
        for t, key, value in s["points"]:
            assert isinstance(value, float) and value != 0
            date.fromisoformat(t)
            if s["name"] == "monthly_spend":
                assert key is None
            else:
                assert key in categories and KEY_RE.fullmatch(key)
                assert key not in merchants
    weeks = [date.fromisoformat(t) for t, _, _ in doc["series"][1]["points"]]
    assert all(w.weekday() == 0 for w in weeks)
    months = [date.fromisoformat(t) for t, _, _ in doc["series"][2]["points"]]
    assert all(m.day == 1 for m in months) and months == sorted(months)


def test_daily_totals_match_the_mart(doc, sample_db):
    with connect(sample_db) as conn:
        total = conn.execute(
            f"""select sum(net_spend) from marts.fct_daily_spend_by_category
                where spend_date > (select max(spend_date) from marts.fct_daily_spend_by_category)
                                   - {summary.DAILY_DAYS}"""
        ).fetchone()[0]
    points = doc["series"][0]["points"]
    assert round(sum(v for _, _, v in points), 2) == pytest.approx(float(total), abs=0.05)
    days = {date.fromisoformat(t) for t, _, _ in points}
    assert max(days) - min(days) < timedelta(days=summary.DAILY_DAYS)


@pytest.mark.skipif(not MONITOR_SUMMARY.exists(), reason="pipeline-monitor isn't next to this repo")
def test_pipeline_monitor_accepts_it(doc):
    """Run the real validator from the pipeline-monitor repo next door."""
    import importlib
    import sys

    root = str(MONITOR_SUMMARY.parents[1])
    sys.path.insert(0, root)
    try:
        module = importlib.import_module("pipeline_monitor.summary")
        parsed = module.parse_summary(json.loads(json.dumps(doc)), expected_name="amex")
    finally:
        sys.path.remove(root)
        for name in [n for n in sys.modules if n.split(".")[0] == "pipeline_monitor"]:
            del sys.modules[name]
    assert len(parsed.series) == 3


@pytest.mark.parametrize(
    ("row", "ok"),
    [
        ((date(2026, 1, 5), "groceries", 12.345), True),
        ((date(2026, 1, 5), None, -3), True),
        ((date(2026, 1, 5), "Whole Foods", 5), False),
        ((date(2026, 1, 5), "a" * 41, 5), False),
        ((datetime(2026, 1, 5, tzinfo=UTC), "groceries", 5), False),
        (("2026-01-05", "groceries", 5), False),
        ((date(2026, 1, 5), "groceries", float("nan")), False),
        ((date(2026, 1, 5), "groceries", 2e9), False),
        ((date(2026, 1, 5), "groceries", "abc"), False),
    ],
)
def test_point_filter(row, ok):
    point = _point(*row)
    assert (point is not None) == ok
    if ok:
        assert point[2] == round(float(row[2]), 2)


def test_write_is_atomic_and_group_readable(tmp_path, doc):
    path = write_summary(tmp_path, doc)
    assert json.loads(path.read_text()) == doc
    assert stat.S_IMODE(path.stat().st_mode) == 0o640
    assert not (tmp_path / "summary.json.tmp").exists()


def _run_summary_only(db, instance=None):
    return materialize(
        ALL_ASSETS,
        selection=AssetSelection.assets(pipeline_monitor_summary),
        instance=instance or DagsterInstance.ephemeral(),
        resources={"amex": AmexData(db_path=str(db))},
        raise_on_error=False,
    )


def _metadata(result):
    [event] = result.get_asset_materialization_events()
    return {k: getattr(v, "value", v) for k, v in event.materialization.metadata.items()}


def test_asset_skips_without_the_setting(sample_db, tmp_path, monkeypatch):
    monkeypatch.delenv(summary.SUMMARY_DIR_ENV, raising=False)
    result = _run_summary_only(sample_db)
    assert result.success and _metadata(result)["written"] is False


def test_asset_writes_with_the_setting(sample_db, tmp_path, monkeypatch):
    monkeypatch.setenv(summary.SUMMARY_DIR_ENV, str(tmp_path))
    result = _run_summary_only(sample_db)
    meta = _metadata(result)
    assert result.success and meta["written"] is True
    assert meta["daily_spend_by_category"] > 0
    doc = json.loads((tmp_path / "summary.json").read_text())
    assert doc["pipeline"] == "amex"


def test_asset_never_fails_the_run(tmp_path, monkeypatch):
    monkeypatch.setenv(summary.SUMMARY_DIR_ENV, str(tmp_path))
    empty = tmp_path / "empty.duckdb"
    duckdb.connect(str(empty)).close()  # no marts: the queries fail
    result = _run_summary_only(empty)
    meta = _metadata(result)
    assert result.success and meta["written"] is False and meta["error"] == "CatalogException"
    assert not (tmp_path / "summary.json").exists()
