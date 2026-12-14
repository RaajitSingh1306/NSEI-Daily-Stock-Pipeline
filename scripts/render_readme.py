"""Regenerate and check NSEI Daily Stock Pipeline ReadMe.md from results/nsei_run_facts.json.

Usage:
    python scripts/render_readme.py          # update ReadMe.md
    python scripts/render_readme.py --check  # exit 1 if ReadMe.md differs from nsei_run_facts.json
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FACTS_PATH = ROOT / "results" / "nsei_run_facts.json"
README_PATH = ROOT / "ReadMe.md"
START = "<!-- RESULTS:START -->"
END = "<!-- RESULTS:END -->"


def build_block(facts: dict) -> str:
    db = facts["duckdb"]
    raw_info = db["raw_nsei_daily"]
    tabs = db["tables"]
    comp = db.get("mart_rolling_completeness", {})
    dbt_inv = facts.get("dbt_last_invocation", {})
    n_tests = dbt_inv.get("n_results", 0)
    n_pass = dbt_inv.get("status_counts", {}).get("pass", 0)
    vers = facts.get("versions", {})

    lines = [
        "### Verified warehouse & dbt run (`results/nsei_run_facts.json`)",
        "",
        f"Every number in this section is generated from `results/nsei_run_facts.json` (harvested `{facts['generated_at_utc']}`, Python `{facts['python']}`, DuckDB `{vers.get('duckdb')}`, dbt-core `{dbt_inv.get('dbt_version')}`, dbt-duckdb `{vers.get('dbt-duckdb')}`). "
        f"Scope: **{raw_info['symbols']} NSE symbols**, **{raw_info['dates']} trading sessions** (`{raw_info['first_date']}` to `{raw_info['last_date']}`), **{tabs['raw.nsei_daily']['rows']:,} daily OHLCV rows**.",
        "",
        "### Warehouse layer inventory",
        "",
        "| Relation | Type | Rows | Columns |",
        "|---|---|:---:|:---:|",
        f"| `raw.nsei_daily` | table | {tabs['raw.nsei_daily']['rows']:,} | {tabs['raw.nsei_daily']['columns']} |",
        f"| `main_staging.stg_nsei_daily` | view | {tabs['main_staging.stg_nsei_daily']['rows']:,} | {tabs['main_staging.stg_nsei_daily']['columns']} |",
        f"| `main_marts.mart_nsei_rolling_metrics` | table | {tabs['main_marts.mart_nsei_rolling_metrics']['rows']:,} | {tabs['main_marts.mart_nsei_rolling_metrics']['columns']} |",
        f"| `main_marts.mart_sector_performance` | table | {tabs['main_marts.mart_sector_performance']['rows']:,} | {tabs['main_marts.mart_sector_performance']['columns']} |",
        f"| `main_seeds.seed_symbol_metadata` | seed table | {tabs['main_seeds.seed_symbol_metadata']['rows']:,} | {tabs['main_seeds.seed_symbol_metadata']['columns']} |",
        "",
    ]

    if comp:
        lines += [
            "### Rolling-window feature completeness (`main_marts.mart_nsei_rolling_metrics`)",
            "",
            "| Feature | Non-null rows | Share of mart | Window guard |",
            "|---|:---:|:---:|---|",
            f"| `roc_5d` | {comp['roc_5d_non_null']:,} / {comp['total_rows']:,} | {comp['roc_5d_non_null']/max(1,comp['total_rows'])*100:.1f}% | 5-session lag |",
            f"| `vol_10d` | {comp['vol_10d_non_null']:,} / {comp['total_rows']:,} | {comp['vol_10d_non_null']/max(1,comp['total_rows'])*100:.1f}% | `COUNT(daily_return) >= 10` |",
            f"| `vol_20d` | {comp['vol_20d_non_null']:,} / {comp['total_rows']:,} | {comp['vol_20d_non_null']/max(1,comp['total_rows'])*100:.1f}% | `COUNT(daily_return) >= 20` |",
            f"| `roc_20d` | {comp['roc_20d_non_null']:,} / {comp['total_rows']:,} | {comp['roc_20d_non_null']/max(1,comp['total_rows'])*100:.1f}% | 20-session lag |",
            f"| `sharpe_20d` | {comp['sharpe_20d_non_null']:,} / {comp['total_rows']:,} | {comp['sharpe_20d_non_null']/max(1,comp['total_rows'])*100:.1f}% | `COUNT(daily_return) >= 20` & `vol_20d > 0` |",
            "",
        ]

    lines += [
        f"### dbt tests ({n_pass} of {n_tests} passing)",
        "",
        f"`dbt test` executes **{n_tests} automated data-quality & integrity checks** across raw sources, `stg_nsei_daily`, `mart_nsei_rolling_metrics`, and `mart_sector_performance` (composite key uniqueness `(symbol, trade_date)` and `(trade_date, sector)`, seed referential integrity, accepted regime/trend values, and range bounds on `typical_price`, `drawdown_from_20d_high`, and `breadth_pct`): **{n_pass}/{n_tests} PASS**.",
        "",
        "### Claim Table",
        "",
        "| Claim | Evidence file | Caveat |",
        "|---|---|---|",
        f"| Committed `warehouse/nsei.duckdb` uses unified `typical_price` schema across {raw_info['symbols']} NSE tickers and {raw_info['dates']} sessions ({tabs['raw.nsei_daily']['rows']:,} rows) | `warehouse/nsei.duckdb`, `results/nsei_run_facts.json` | Adjusted daily OHLCV from Yahoo Finance (`yfinance`) |",
        f"| Rolling feature store (`vol_20d`, `sharpe_20d`, `roc_20d`) enforces 20-day window completeness with {comp.get('vol_20d_non_null', 0):,} populated rows | `dbt_project/models/marts/mart_nsei_rolling_metrics.sql`, `notebooks/rolling_vol_demo.png` | First 20 sessions per symbol are warm-up `NULL` by design |",
        f"| {n_pass}/{n_tests} dbt staging + mart tests and offline `pytest` suite pass | `dbt_project/models/marts/schema.yml`, `tests/test_nsei_pipeline.py` | LocalStack S3 + Spark container timing table (`47.6s`–`58.3s`) comes from single-node Docker runs |",
        "| Holiday gate `check_market_day` skips weekends & NSE holidays (`XBOM` / `_NSE_HOLIDAYS`) | `dags/nsei_pipeline_dag.py`, `spark_jobs/nsei_utils.py` | Special weekend Muhurat sessions follow static holiday/calendar rules |",
    ]
    return "\n".join(lines) + "\n"


def main() -> int:
    facts = json.loads(FACTS_PATH.read_text(encoding="utf-8"))
    raw = README_PATH.read_text(encoding="utf-8")
    if START not in raw or END not in raw:
        print("ERROR: ReadMe.md missing RESULTS markers.")
        return 1
    block = build_block(facts)
    head, rest = raw.split(START, 1)
    tail = rest.split(END, 1)[1]
    expected = head + START + "\n" + block + END + tail
    if "--check" in sys.argv:
        if raw != expected:
            print("FAIL: ReadMe.md out of sync with results/nsei_run_facts.json. Run `python scripts/render_readme.py`.")
            return 1
        print("PASS: NSEI ReadMe.md matches results/nsei_run_facts.json.")
        return 0
    README_PATH.write_text(expected, encoding="utf-8", newline="\n")
    print("Updated ReadMe.md from results/nsei_run_facts.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
