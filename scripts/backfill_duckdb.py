"""Vectorized 30-ticker 1-year NSEI backfill & DuckDB/dbt rebuild script.

Splits cleanly into:
  --download-only : fetches 1 year of daily OHLCV for all 30 seed tickers via yfinance -> data/backfill_30_1y.parquet
  --build-only    : transforms data/backfill_30_1y.parquet (or migrates existing raw.nsei_daily) -> warehouse/nsei.duckdb,
                    runs dbt seed + dbt run + dbt test, harvests results/nsei_run_facts.json, and renders rolling_vol_demo.png
  (no flags)      : runs download then build
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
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
    import yfinance as yf

    seeds = pd.read_csv(SEED_CSV)
    symbols = [s.strip() for s in seeds["symbol"].tolist() if str(s).strip()]
    tickers = [f"{s}.NS" for s in symbols]
    print(f"Downloading {len(tickers)} NSE symbols ({start} -> {end}) ...")
    raw = yf.download(tickers, start=start, end=end, interval="1d", group_by="ticker", auto_adjust=True, progress=False, threads=False)
    if raw.empty:
        raise RuntimeError("yfinance returned empty DataFrame")

    rows = []
    now_ts = datetime.now(timezone.utc).replace(tzinfo=None)
    for sym in symbols:
        tkr = f"{sym}.NS"
        if isinstance(raw.columns, pd.MultiIndex):
            if tkr not in raw.columns.get_level_values(0):
                continue
            sub = raw[tkr].copy()
        else:
            sub = raw.copy()
        sub = sub.dropna(subset=["Close"]).reset_index()
        sub.columns = [str(c).lower().replace(" ", "_") for c in sub.columns]
        if "date" in sub.columns:
            sub = sub.rename(columns={"date": "trade_date"})
        if sub.empty:
            continue
        sub["symbol"] = sym
        sub["ingested_at"] = now_ts
        rows.append(sub[["symbol", "trade_date", "open", "high", "low", "close", "volume", "ingested_at"]])

    full = pd.concat(rows, ignore_index=True)
    full["trade_date"] = pd.to_datetime(full["trade_date"]).dt.date
    CACHE_PARQUET.parent.mkdir(parents=True, exist_ok=True)
    full.to_parquet(CACHE_PARQUET, index=False)
    print(f"Saved {len(full)} raw rows across {full['symbol'].nunique()} symbols -> {CACHE_PARQUET}")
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
    clean = df[good_mask].sort_values(["symbol", "trade_date"]).reset_index(drop=True)

    clean["prev_close"] = clean.groupby("symbol")["close"].shift(1)
    valid_prev = clean["prev_close"].notna() & (clean["prev_close"] != 0)
    clean["daily_return"] = np.where(valid_prev, (clean["close"] - clean["prev_close"]) / clean["prev_close"], np.nan)
    clean["typical_price"] = (clean["high"] + clean["low"] + clean["close"]) / 3.0
    clean["dollar_volume"] = clean["close"] * clean["volume"].astype(float)
    clean["intraday_range_pct"] = np.where(
        clean["open"] != 0,
        (clean["high"] - clean["low"]) / clean["open"] * 100.0,
        np.nan,
    )
    clean["gap_pct"] = np.where(
        valid_prev,
        (clean["open"] - clean["prev_close"]) / clean["prev_close"] * 100.0,
        np.nan,
    )
    clean["is_green"] = clean["close"] >= clean["open"]
    now_ts = datetime.now(timezone.utc).replace(tzinfo=None)
    if "ingested_at" not in clean.columns:
        clean["ingested_at"] = now_ts
    clean["processed_at"] = now_ts
    clean["pipeline_run_id"] = run_id
    return clean[RAW_COLS]


def build_warehouse() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(DB_PATH))
    con.execute("CREATE SCHEMA IF NOT EXISTS raw;")
    cols = {
        r[0]
        for r in con.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema='raw' AND table_name='nsei_daily'"
        ).fetchall()
    }
    if "vwap" in cols and "typical_price" not in cols:
        print("Migrating raw.nsei_daily column vwap -> typical_price ...")
        con.execute("ALTER TABLE raw.nsei_daily RENAME COLUMN vwap TO typical_price;")

    con.execute(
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
        con.execute("DELETE FROM raw.nsei_daily;")
        con.register("enriched_df", enriched)
        col_csv = ", ".join(RAW_COLS)
        con.execute(f"INSERT INTO raw.nsei_daily ({col_csv}) SELECT {col_csv} FROM enriched_df;")
        con.unregister("enriched_df")
        print(f"Loaded {len(enriched)} enriched rows into {DB_PATH}")
    else:
        n_existing = con.execute("SELECT COUNT(*) FROM raw.nsei_daily").fetchone()[0]
        print(f"No {CACHE_PARQUET} found; migrated existing {n_existing} rows in {DB_PATH}")
    con.close()

    env = dict(os.environ)
    env["NSEI_DB"] = str(DB_PATH.resolve())
    env["NSEI_RUN_RESULTS"] = str((DBT_DIR / "target" / "run_results.json").resolve())

    for subcmd in ("seed", "run", "test"):
        print(f"Running dbt {subcmd} ...")
        r = subprocess.run(
            [sys.executable, "-m", "dbt.cli.main", subcmd, "--profiles-dir", str(DBT_DIR), "--project-dir", str(DBT_DIR)],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
        )
        print(r.stdout[-1500:])
        if r.returncode != 0:
            print(r.stderr[-1500:])
            raise RuntimeError(f"dbt {subcmd} failed")

    # Harvest facts JSON (preserving historical Airflow container timing table if present)
    prev_timings = None
    if FACTS_JSON.exists():
        import json
        prev_timings = json.loads(FACTS_JSON.read_text(encoding="utf-8")).get("task_timing_seconds")

    hr = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "harvest_run_facts.py")],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    import json
    facts = json.loads(hr.stdout)
    if prev_timings and ("error" in facts.get("task_timing_seconds", {}) or not facts.get("task_timing_seconds")):
        facts["task_timing_seconds"] = prev_timings
    FACTS_JSON.parent.mkdir(parents=True, exist_ok=True)
    FACTS_JSON.write_text(json.dumps(facts, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    print(f"Updated {FACTS_JSON}")

    subprocess.run([sys.executable, str(ROOT / "notebooks" / "demo.py")], cwd=ROOT, check=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--download-only", action="store_true")
    ap.add_argument("--build-only", action="store_true")
    ap.add_argument("--start", default="2025-11-15")
    ap.add_argument("--end", default="2026-12-12")
    args = ap.parse_args()

    if args.download_only:
        download_30_tickers(start=args.start, end=args.end)
    elif args.build_only:
        build_warehouse()
    else:
        download_30_tickers(start=args.start, end=args.end)
        build_warehouse()


if __name__ == "__main__":
    main()
