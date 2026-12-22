"""Vectorized 30-ticker 1-year NSEI backfill & DuckDB/dbt rebuild script.

Splits cleanly into:
  --download-only : fetches 1 year of daily OHLCV for all 30 seed tickers via yfinance -> data/backfill_30_1y.parquet
  --build-only    : transforms data/backfill_30_1y.parquet (or migrates existing raw.nsei_daily) -> warehouse/nsei.duckdb,
                    runs dbt seed + dbt run + dbt test, harvests results/nsei_run_facts.json, and renders rolling_vol_demo.png
  (no flags)      : runs download then build
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import sys

import duckdb
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
SEED_CSV = ROOT / "dbt_project" / "seeds" / "seed_symbol_metadata.csv"
CACHE_PARQUET = ROOT / "data" / "backfill_30_1y.parquet"
DB_PATH = ROOT / "warehouse" / "nsei.duckdb"
DBT_DIR = ROOT / "dbt_project"
FACTS_JSON = ROOT / "results" / "nsei_run_facts.json"

RAW_COLS = [
    "symbol",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "prev_close",
    "daily_return",
    "typical_price",
    "dollar_volume",
    "intraday_range_pct",
    "gap_pct",
    "is_green",
    "ingested_at",
    "processed_at",
    "pipeline_run_id",
]


def download_30_tickers(start: str = "2025-11-15", end: str = "2026-12-12") -> Path:
    """Download daily OHLCV history for the seeded NSE symbols to CACHE_PARQUET."""
    import yfinance as yf

    seeds = pd.read_csv(SEED_CSV)
    symbols = [symbol.strip() for symbol in seeds["symbol"].tolist() if str(symbol).strip()]
    tickers = [f"{symbol}.NS" for symbol in symbols]
    print(f"Downloading {len(tickers)} NSE symbols ({start} -> {end}) ...")
    raw_df = yf.download(tickers, start=start, end=end, interval="1d", group_by="ticker", auto_adjust=True, progress=False, threads=False)
    if raw_df.empty:
        raise RuntimeError("yfinance returned empty DataFrame")

    rows = []
    current_ts = datetime.now(timezone.utc).replace(tzinfo=None)
    for symbol in symbols:
        ticker = f"{symbol}.NS"
        if isinstance(raw_df.columns, pd.MultiIndex):
            if ticker not in raw_df.columns.get_level_values(0):
                continue
            subset = raw_df[ticker].copy()
        else:
            subset = raw_df.copy()
        subset = subset.dropna(subset=["Close"]).reset_index()
        subset.columns = [str(col).lower().replace(" ", "_") for col in subset.columns]
        if "date" in subset.columns:
            subset = subset.rename(columns={"date": "trade_date"})
        if subset.empty:
            continue
        subset["symbol"] = symbol
        subset["ingested_at"] = current_ts
        rows.append(subset[["symbol", "trade_date", "open", "high", "low", "close", "volume", "ingested_at"]])

    combined_df = pd.concat(rows, ignore_index=True)
    combined_df["trade_date"] = pd.to_datetime(combined_df["trade_date"]).dt.date
    CACHE_PARQUET.parent.mkdir(parents=True, exist_ok=True)
    combined_df.to_parquet(CACHE_PARQUET, index=False)
    print(f"Saved {len(combined_df)} raw rows across {combined_df['symbol'].nunique()} symbols -> {CACHE_PARQUET}")
    return CACHE_PARQUET


def transform_features(raw_df: pd.DataFrame, run_id: str = "backfill_30_1y") -> pd.DataFrame:
    """Apply exact transform_nsei.py feature rules and DQ quarantine filter."""
    df = raw_df.copy()
    df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.date
    for col in ("open", "high", "low", "close"):
        df[col] = pd.to_numeric(df[col], errors="coerce").astype(float)
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce").fillna(0).astype("int64")

    # Quarantine bad rows matching transform_nsei.py
    good_mask = df["close"].notna() & (df["close"] > 0) & (df["volume"] > 0) & (df["high"] >= df["low"])
    clean_df = df[good_mask].sort_values(["symbol", "trade_date"]).reset_index(drop=True)

    clean_df["prev_close"] = clean_df.groupby("symbol")["close"].shift(1)
    valid_prev = clean_df["prev_close"].notna() & (clean_df["prev_close"] != 0)
    clean_df["daily_return"] = np.where(valid_prev, (clean_df["close"] - clean_df["prev_close"]) / clean_df["prev_close"], np.nan)
    clean_df["typical_price"] = (clean_df["high"] + clean_df["low"] + clean_df["close"]) / 3.0
    clean_df["dollar_volume"] = clean_df["close"] * clean_df["volume"].astype(float)
    clean_df["intraday_range_pct"] = np.where(
        clean_df["open"] != 0,
        (clean_df["high"] - clean_df["low"]) / clean_df["open"] * 100.0,
        np.nan,
    )
    clean_df["gap_pct"] = np.where(
        valid_prev,
        (clean_df["open"] - clean_df["prev_close"]) / clean_df["prev_close"] * 100.0,
        np.nan,
    )
    clean_df["is_green"] = clean_df["close"] >= clean_df["open"]
    current_ts = datetime.now(timezone.utc).replace(tzinfo=None)
    if "ingested_at" not in clean_df.columns:
        clean_df["ingested_at"] = current_ts
    clean_df["processed_at"] = current_ts
    clean_df["pipeline_run_id"] = run_id
    return clean_df[RAW_COLS]


def build_warehouse() -> None:
    """Load enriched rows into DuckDB, run dbt seed/run/test, harvest facts, and render the demo plot."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(DB_PATH))
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw;")
    existing_columns = {
        row[0]
        for row in conn.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema='raw' AND table_name='nsei_daily'"
        ).fetchall()
    }
    if "vwap" in existing_columns and "typical_price" not in existing_columns:
        print("Migrating raw.nsei_daily column vwap -> typical_price ...")
        conn.execute("ALTER TABLE raw.nsei_daily RENAME COLUMN vwap TO typical_price;")

    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.nsei_daily (
            symbol               VARCHAR,
            trade_date           DATE,
            open                 DOUBLE,
            high                 DOUBLE,
            low                  DOUBLE,
            close                DOUBLE,
            volume               BIGINT,
            prev_close           DOUBLE,
            daily_return         DOUBLE,
            typical_price        DOUBLE,
            dollar_volume        DOUBLE,
            intraday_range_pct   DOUBLE,
            gap_pct              DOUBLE,
            is_green             BOOLEAN,
            ingested_at          TIMESTAMP,
            processed_at         TIMESTAMP,
            pipeline_run_id      VARCHAR
        );
        """
    )

    if CACHE_PARQUET.exists():
        raw_df = pd.read_parquet(CACHE_PARQUET)
        enriched = transform_features(raw_df)
        conn.execute("DELETE FROM raw.nsei_daily;")
        conn.register("enriched_df", enriched)
        col_csv = ", ".join(RAW_COLS)
        conn.execute(f"INSERT INTO raw.nsei_daily ({col_csv}) SELECT {col_csv} FROM enriched_df;")
        conn.unregister("enriched_df")
        print(f"Loaded {len(enriched)} enriched rows into {DB_PATH}")
    else:
        n_existing = conn.execute("SELECT COUNT(*) FROM raw.nsei_daily").fetchone()[0]
        print(f"No {CACHE_PARQUET} found; migrated existing {n_existing} rows in {DB_PATH}")
    conn.close()

    env = dict(os.environ)
    env["NSEI_DB"] = str(DB_PATH.resolve())
    env["NSEI_RUN_RESULTS"] = str((DBT_DIR / "target" / "run_results.json").resolve())

    for dbt_command in ("seed", "run", "test"):
        print(f"Running dbt {dbt_command} ...")
        result = subprocess.run(
            [sys.executable, "-m", "dbt.cli.main", dbt_command, "--profiles-dir", str(DBT_DIR), "--project-dir", str(DBT_DIR)],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
        )
        print(result.stdout[-1500:])
        if result.returncode != 0:
            print(result.stderr[-1500:])
            raise RuntimeError(f"dbt {dbt_command} failed")

    # Harvest facts JSON (preserving historical Airflow container timing table if present)
    prev_timings = None
    if FACTS_JSON.exists():
        import json
        prev_timings = json.loads(FACTS_JSON.read_text(encoding="utf-8")).get("task_timing_seconds")

    harvest_result = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "harvest_run_facts.py")],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    import json
    facts = json.loads(harvest_result.stdout)
    if prev_timings and ("error" in facts.get("task_timing_seconds", {}) or not facts.get("task_timing_seconds")):
        facts["task_timing_seconds"] = prev_timings
    FACTS_JSON.parent.mkdir(parents=True, exist_ok=True)
    FACTS_JSON.write_text(json.dumps(facts, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    print(f"Updated {FACTS_JSON}")

    subprocess.run([sys.executable, str(ROOT / "notebooks" / "demo.py")], cwd=ROOT, check=True)


def main():
    """Parse CLI flags and run download and/or warehouse build steps."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--download-only", action="store_true")
    parser.add_argument("--build-only", action="store_true")
    parser.add_argument("--start", default="2025-11-15")
    parser.add_argument("--end", default="2026-12-12")
    args = parser.parse_args()

    if args.download_only:
        download_30_tickers(start=args.start, end=args.end)
    elif args.build_only:
        build_warehouse()
    else:
        download_30_tickers(start=args.start, end=args.end)
        build_warehouse()


if __name__ == "__main__":
    main()
