"""
demo.py
-------
Connects to the DuckDB warehouse and visualises the rolling metrics mart.
Run this after the pipeline has executed at least once.

Usage:
    python notebooks/demo.py
"""
import duckdb
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pathlib import Path

DB_PATH = Path("warehouse/nsei.duckdb")

def main():
    con = duckdb.connect(str(DB_PATH), read_only=True)

    # Rolling metrics mart
    df = con.execute("""
        SELECT trade_date, symbol, close_price, vol_20d, return_20d_avg
        FROM main_marts.mart_nsei_rolling_metrics
        ORDER BY trade_date DESC
        LIMIT 500
    """).df()
    print(df.head(10))

    # Sector performance mart
    sector = con.execute("""
        SELECT trade_date, sector, sector_return, sector_vol
        FROM main_marts.mart_sector_performance
        ORDER BY trade_date DESC, sector_return DESC
    """).df()
    print("\nSector Performance:")
    print(sector)

    # Plot rolling vol for top 3 symbols
    plt.figure(figsize=(10, 5))
    for sym in sorted(df["symbol"].unique())[:3]:
        sub = df[df["symbol"] == sym].dropna(subset=["vol_20d"]).sort_values("trade_date")
        if not sub.empty:
            plt.plot(sub["trade_date"], sub["vol_20d"] * (252 ** 0.5) * 100, label=sym)
    plt.title("20-Day Annualised Rolling Volatility (%) — NSEI Top Symbols")
    plt.ylabel("Annualised Volatility (%)")
    plt.legend()
    plt.grid(True, alpha=0.25)
    plt.tight_layout()
    plt.savefig("notebooks/rolling_vol_demo.png", dpi=150)
    plt.close()
    print("\nSaved -> notebooks/rolling_vol_demo.png")

if __name__ == "__main__":
    main()
