import json
import subprocess
import sys
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.backfill_duckdb import transform_features  # noqa: E402
from spark_jobs.nsei_utils import is_trading_day  # noqa: E402


def test_holiday_and_weekend_gate():
    assert is_trading_day("2026-01-26") is False  # Republic Day holiday
    assert is_trading_day("2026-12-13") is False  # Sunday
    assert is_trading_day("2026-12-12") is False  # Saturday
    assert is_trading_day("2026-12-11") is True   # Friday trading day


def test_transform_features_and_quarantine():
    raw = pd.DataFrame(
        [
            {"symbol": "RELIANCE", "trade_date": "2026-01-01", "open": 100.0, "high": 105.0, "low": 97.0, "close": 103.0, "volume": 1000},
            {"symbol": "RELIANCE", "trade_date": "2026-01-02", "open": 104.0, "high": 110.0, "low": 101.0, "close": 108.15, "volume": 2000},
            # Bad row: high < low -> must be quarantined/dropped
            {"symbol": "RELIANCE", "trade_date": "2026-01-05", "open": 100.0, "high": 90.0, "low": 95.0, "close": 92.0, "volume": 500},
            # Bad row: non-positive close -> must be quarantined/dropped
            {"symbol": "TCS", "trade_date": "2026-01-01", "open": 100.0, "high": 105.0, "low": 95.0, "close": 0.0, "volume": 500},
        ]
    )
    out = transform_features(raw, run_id="unit_test")
    assert len(out) == 2
    assert "typical_price" in out.columns and "vwap" not in out.columns
    assert round(float(out.iloc[0]["typical_price"]), 4) == round((105.0 + 97.0 + 103.0) / 3.0, 4)
    assert round(float(out.iloc[1]["daily_return"]), 6) == 0.05


def test_committed_duckdb_schema_and_marts_populated():
    db_path = ROOT / "warehouse" / "nsei.duckdb"
    assert db_path.exists(), "warehouse/nsei.duckdb must exist"
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        cols = {
            r[0]
            for r in con.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_schema='raw' AND table_name='nsei_daily'"
            ).fetchall()
        }
        assert "typical_price" in cols and "vwap" not in cols

        n_rows, n_syms, n_dates = con.execute(
            "SELECT COUNT(*), COUNT(DISTINCT symbol), COUNT(DISTINCT trade_date) FROM raw.nsei_daily"
        ).fetchone()
        assert n_syms == 30
        assert n_dates >= 200
        assert n_rows >= 5000

        m_tot, vol20_nn, sh20_nn = con.execute(
            "SELECT COUNT(*), COUNT(vol_20d), COUNT(sharpe_20d) FROM main_marts.mart_nsei_rolling_metrics"
        ).fetchone()
        assert m_tot == n_rows
        assert vol20_nn >= 4000
        assert sh20_nn >= 4000

        sec_rows = con.execute("SELECT COUNT(*) FROM main_marts.mart_sector_performance").fetchone()[0]
        assert sec_rows >= 1500
    finally:
        con.close()


def test_facts_json_and_readme_sync():
    facts = json.loads((ROOT / "results" / "nsei_run_facts.json").read_text(encoding="utf-8"))
    assert facts["duckdb"]["raw_nsei_daily"]["symbols"] == 30
    assert facts["dbt_last_invocation"]["status_counts"].get("pass", 0) >= 20
    assert (ROOT / "notebooks" / "rolling_vol_demo.png").exists()

    r = subprocess.run([sys.executable, "scripts/render_readme.py", "--check"], cwd=ROOT, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr
