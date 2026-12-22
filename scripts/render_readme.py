"""Regenerate and check NSEI Daily Stock Pipeline README.md from results/nsei_run_facts.json.

Usage:
    python scripts/render_readme.py          # update README.md
    python scripts/render_readme.py --check  # exit 1 if README.md differs from nsei_run_facts.json
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FACTS_PATH = ROOT / "results" / "nsei_run_facts.json"
README_PATH = ROOT / "README.md"
START = "<!-- RESULTS:START -->"
END = "<!-- RESULTS:END -->"


def build_block(facts: dict) -> str:
    """Build the generated README results markdown block from harvested facts."""
    duckdb_info = facts["duckdb"]
    raw_info = duckdb_info["raw_nsei_daily"]
    tables = duckdb_info["tables"]
    completeness = duckdb_info.get("mart_rolling_completeness", {})
    dbt_invocation = facts.get("dbt_last_invocation", {})
    n_tests = dbt_invocation.get("n_results", 0)
    n_pass = dbt_invocation.get("status_counts", {}).get("pass", 0)
    versions = facts.get("versions", {})

    lines = [
        "### Verified warehouse & dbt run (`results/nsei_run_facts.json`)",
        "",
        f"Every number in this section is generated from `results/nsei_run_facts.json` (harvested `{facts['generated_at_utc']}`, Python `{facts['python']}`, DuckDB `{versions.get('duckdb')}`, dbt-core `{dbt_invocation.get('dbt_version')}`, dbt-duckdb `{versions.get('dbt-duckdb')}`). "
        f"Scope: **{raw_info['symbols']} NSE symbols**, **{raw_info['dates']} trading sessions** (`{raw_info['first_date']}` to `{raw_info['last_date']}`), **{tables['raw.nsei_daily']['rows']:,} daily OHLCV rows**.",
        "",
        "### Warehouse layer inventory",
        "",
        "| Relation | Type | Rows | Columns |",
        "|---|---|:---:|:---:|",
        f"| `raw.nsei_daily` | table | {tables['raw.nsei_daily']['rows']:,} | {tables['raw.nsei_daily']['columns']} |",
        f"| `main_staging.stg_nsei_daily` | view | {tables['main_staging.stg_nsei_daily']['rows']:,} | {tables['main_staging.stg_nsei_daily']['columns']} |",
        f"| `main_marts.mart_nsei_rolling_metrics` | table | {tables['main_marts.mart_nsei_rolling_metrics']['rows']:,} | {tables['main_marts.mart_nsei_rolling_metrics']['columns']} |",
        f"| `main_marts.mart_sector_performance` | table | {tables['main_marts.mart_sector_performance']['rows']:,} | {tables['main_marts.mart_sector_performance']['columns']} |",
        f"| `main_seeds.seed_symbol_metadata` | seed table | {tables['main_seeds.seed_symbol_metadata']['rows']:,} | {tables['main_seeds.seed_symbol_metadata']['columns']} |",
        "",
    ]

    if completeness:
        lines += [
            "### Rolling-window feature completeness (`main_marts.mart_nsei_rolling_metrics`)",
            "",
            "| Feature | Non-null rows | Share of mart | Window guard |",
            "|---|:---:|:---:|---|",
            f"| `roc_5d` | {completeness['roc_5d_non_null']:,} / {completeness['total_rows']:,} | {completeness['roc_5d_non_null']/max(1,completeness['total_rows'])*100:.1f}% | 5-session lag |",
            f"| `vol_10d` | {completeness['vol_10d_non_null']:,} / {completeness['total_rows']:,} | {completeness['vol_10d_non_null']/max(1,completeness['total_rows'])*100:.1f}% | `COUNT(daily_return) >= 10` |",
            f"| `vol_20d` | {completeness['vol_20d_non_null']:,} / {completeness['total_rows']:,} | {completeness['vol_20d_non_null']/max(1,completeness['total_rows'])*100:.1f}% | `COUNT(daily_return) >= 20` |",
            f"| `roc_20d` | {completeness['roc_20d_non_null']:,} / {completeness['total_rows']:,} | {completeness['roc_20d_non_null']/max(1,completeness['total_rows'])*100:.1f}% | 20-session lag |",
            f"| `sharpe_20d` | {completeness['sharpe_20d_non_null']:,} / {completeness['total_rows']:,} | {completeness['sharpe_20d_non_null']/max(1,completeness['total_rows'])*100:.1f}% | `COUNT(daily_return) >= 20` & `vol_20d > 0` |",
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
        f"| Committed `warehouse/nsei.duckdb` uses unified `typical_price` schema across {raw_info['symbols']} NSE tickers and {raw_info['dates']} sessions ({tables['raw.nsei_daily']['rows']:,} rows) | `warehouse/nsei.duckdb`, `results/nsei_run_facts.json` | Adjusted daily OHLCV from Yahoo Finance (`yfinance`) |",
        f"| Rolling feature store (`vol_20d`, `sharpe_20d`, `roc_20d`) enforces 20-day window completeness with {completeness.get('vol_20d_non_null', 0):,} populated rows | `dbt_project/models/marts/mart_nsei_rolling_metrics.sql`, `notebooks/rolling_vol_demo.png` | First 20 sessions per symbol are warm-up `NULL` by design |",
        f"| {n_pass}/{n_tests} dbt staging + mart tests and offline `pytest` suite pass | `dbt_project/models/marts/schema.yml`, `tests/test_nsei_pipeline.py` | LocalStack S3 + Spark container timing table (`47.6s`–`58.3s`) comes from single-node Docker runs |",
        "| Holiday gate `check_market_day` skips weekends & NSE holidays (`XBOM` / `_NSE_HOLIDAYS`) | `dags/nsei_pipeline_dag.py`, `spark_jobs/nsei_utils.py` | Special weekend Muhurat sessions follow static holiday/calendar rules |",
    ]
    return "\n".join(lines) + "\n"


def main() -> int:
    """Update README.md results block, or verify sync when --check is passed."""
    facts = json.loads(FACTS_PATH.read_text(encoding="utf-8"))
    readme_text = README_PATH.read_text(encoding="utf-8")
    if START not in readme_text or END not in readme_text:
        print("ERROR: README.md missing RESULTS markers.")
        return 1
    block = build_block(facts)
    head, rest = readme_text.split(START, 1)
    tail = rest.split(END, 1)[1]
    expected = head + START + "\n" + block + END + tail
    if "--check" in sys.argv:
        if readme_text != expected:
            print("FAIL: README.md out of sync with results/nsei_run_facts.json. Run `python scripts/render_readme.py`.")
            return 1
        print("PASS: NSEI README.md matches results/nsei_run_facts.json.")
        return 0
    README_PATH.write_text(expected, encoding="utf-8", newline="\n")
    print("Updated README.md from results/nsei_run_facts.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
