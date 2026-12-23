# NSEI Daily Stock Pipeline — Financial Data Lakehouse

**Status:** Partial   ·   **Demo:** none (DuckDB/dbt offline warehouse verified; full Airflow + LocalStack + Spark runs via Docker)   ·   **Repo:** [GitHub](https://github.com/RaajitSingh1306/NSEI-Daily-Stock-Pipeline)

An automated financial data lakehouse and rolling-feature store for 30 NSE equities built with **Airflow, Spark, LocalStack S3, DuckDB, and dbt**. The committed warehouse (`warehouse/nsei.duckdb`) was built by **`scripts/backfill_duckdb.py` + dbt-duckdb** (not by the Airflow/Spark/LocalStack Docker path) and holds **7,920 daily OHLCV rows** across **264 trading sessions** (`2025-11-17` to `2026-12-11`), with **27/27 dbt data-quality tests passing** and rolling 20-day features populated at **92.4% completeness** (`7,320 / 7,920` rows, excluding the intentional 20-day warm-up window). Its 20-day rolling Sharpe uses a **6.5% annual risk-free rate** to match the other market projects in this portfolio.

## Problem

Quantitative analysts and downstream strategy pipelines need clean, deduplicated, holiday-aware daily equity OHLCV bars and rolling risk features (`vol_10d`, `vol_20d`, `roc_5d`, `roc_20d`, `sharpe_20d`) without repeating Yahoo Finance downloads or introducing look-ahead bugs. This project supports **feature-store preparation and sector-performance tracking**.

## Dataset

- **Source:** Yahoo Finance (`yfinance`) adjusted daily OHLCV for 30 NSE tickers (`seed_symbol_metadata.csv`).
- **Size & time range:** 7,920 rows (30 symbols × 264 sessions, `2025-11-17` to `2026-12-11`).
- **Target:** Warehouse feature store (`main_marts.mart_nsei_rolling_metrics`, `main_marts.mart_sector_performance`) — no ML prediction target.
- **License:** Yahoo Finance public market data terms (research use; not audited exchange data).

## Data transformations

- **Holiday gating** (`dags/nsei_pipeline_dag.py`, `spark_jobs/nsei_utils.py`): `check_market_day` skips weekends and NSE holidays (`XBOM` / `_NSE_HOLIDAYS`).
- **Layered dbt transforms:** `raw.nsei_daily` → `main_staging.stg_nsei_daily` (view, unified `typical_price` schema) → `main_marts.mart_nsei_rolling_metrics` (25 cols) and `main_marts.mart_sector_performance` (13 cols, 3,696 rows).
- **Window & leakage checks:** Rolling features use trailing windows only with explicit completeness guards (`COUNT(daily_return) >= 10` / `20` and `vol_20d > 0`).

## Data limitations

- **Short history in committed snapshot:** 1-year backfill (264 sessions); longer histories require re-running backfill.
- **Static holiday rules:** Special weekend Muhurat sessions follow static calendar rules.
- **Vendor source:** Adjusted Yahoo Finance daily bars are not audited exchange feeds and exclude intraday data.

## Approach

- **Architecture choice:** Medallion/layered lakehouse (`raw → staging → marts`) with dbt-duckdb for fast local analytics and reproducible SQL tests, while keeping Airflow + LocalStack S3 + Spark available via Docker Compose for scheduled orchestration.

## System design and implementation

```mermaid
flowchart LR
    A[Yahoo Finance<br/>30 NSE Tickers] --> B[Airflow + Holiday Gate<br/>nsei_pipeline_dag.py]
    B --> C[LocalStack S3 & Spark<br/>spark_jobs/]
    C --> D[DuckDB raw.nsei_daily<br/>warehouse/nsei.duckdb]
    D --> E[dbt Staging & Marts<br/>dbt_project/]
    E --> F[27/27 dbt Tests &<br/>results/nsei_run_facts.json]
```

| Layer | Stack |
| --- | --- |
| Orchestration & Compute | Apache Airflow, PySpark, LocalStack (S3) |
| Warehouse & Transforms | DuckDB, dbt-core, dbt-duckdb |
| Verification | pytest, dbt tests (27/27), `scripts/render_readme.py --check` |

## Repository layout

```text
NSEI Daily Stock Pipeline/
├── dags/            # Airflow DAG (nsei_pipeline_dag.py)
├── spark_jobs/      # Ingestion, validation, holiday utils
├── dbt_project/     # staging & marts SQL models + 27 schema/integrity tests
├── warehouse/       # Committed nsei.duckdb snapshot
├── results/         # nsei_run_facts.json (drives README RESULTS block)
├── scripts/         # render_readme.py, backfill/facts harvest helpers
└── tests/           # Offline pytest suite (test_nsei_pipeline.py)
```

## How to run

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Offline verification (matches CI; no Docker required)
python scripts/render_readme.py --check
python -m pytest -q

# 3. Full local Docker stack (Airflow :8080 admin/admin, LocalStack, Spark)
docker compose -f docker/docker-compose.yml up -d
```

**Expected output:** `render_readme.py --check` prints `PASS: NSEI README.md matches results/nsei_run_facts.json.`

## Results and findings

<!-- RESULTS:START -->
### Verified warehouse & dbt run (`results/nsei_run_facts.json`)

Every number in this section is generated from `results/nsei_run_facts.json` (harvested `2026-12-23T05:30:43+00:00`, Python `3.15.2`, DuckDB `2.0.1`, dbt-core `1.12.7`, dbt-duckdb `1.11.1`). Scope: **30 NSE symbols**, **264 trading sessions** (`2025-11-17` to `2026-12-11`), **7,920 daily OHLCV rows**.

### Warehouse layer inventory

| Relation | Type | Rows | Columns |
|---|---|:---:|:---:|
| `raw.nsei_daily` | table | 7,920 | 17 |
| `main_staging.stg_nsei_daily` | view | 7,920 | 17 |
| `main_marts.mart_nsei_rolling_metrics` | table | 7,920 | 25 |
| `main_marts.mart_sector_performance` | table | 3,696 | 13 |
| `main_seeds.seed_symbol_metadata` | seed table | 30 | 3 |

### Rolling-window feature completeness (`main_marts.mart_nsei_rolling_metrics`)

| Feature | Non-null rows | Share of mart | Window guard |
|---|:---:|:---:|---|
| `roc_5d` | 7,770 / 7,920 | 98.1% | 5-session lag |
| `vol_10d` | 7,620 / 7,920 | 96.2% | `COUNT(daily_return) >= 10` |
| `vol_20d` | 7,320 / 7,920 | 92.4% | `COUNT(daily_return) >= 20` |
| `roc_20d` | 7,320 / 7,920 | 92.4% | 20-session lag |
| `sharpe_20d` | 7,320 / 7,920 | 92.4% | `COUNT(daily_return) >= 20` & `vol_20d > 0` |

### dbt tests (27 of 27 passing)

`dbt test` executes **27 automated data-quality & integrity checks** across raw sources, `stg_nsei_daily`, `mart_nsei_rolling_metrics`, and `mart_sector_performance` (composite key uniqueness `(symbol, trade_date)` and `(trade_date, sector)`, seed referential integrity, accepted regime/trend values, and range bounds on `typical_price`, `drawdown_from_20d_high`, and `breadth_pct`): **27/27 PASS**.

### Claim Table

| Claim | Evidence file | Caveat |
|---|---|---|
| Committed `warehouse/nsei.duckdb` uses unified `typical_price` schema across 30 NSE tickers and 264 sessions (7,920 rows) | `warehouse/nsei.duckdb`, `results/nsei_run_facts.json` | Adjusted daily OHLCV from Yahoo Finance (`yfinance`) |
| Rolling feature store (`vol_20d`, `sharpe_20d`, `roc_20d`) enforces 20-day window completeness with 7,320 populated rows | `dbt_project/models/marts/mart_nsei_rolling_metrics.sql`, `notebooks/rolling_vol_demo.png` | First 20 sessions per symbol are warm-up `NULL` by design |
| 27/27 dbt staging + mart tests and offline `pytest` suite pass | `dbt_project/models/marts/schema.yml`, `tests/test_nsei_pipeline.py` | LocalStack S3 + Spark container timing table (`47.6s`–`58.3s`) comes from single-node Docker runs |
| Holiday gate `check_market_day` skips weekends & NSE holidays (`XBOM` / `_NSE_HOLIDAYS`) | `dags/nsei_pipeline_dag.py`, `spark_jobs/nsei_utils.py` | Special weekend Muhurat sessions follow static holiday/calendar rules |
<!-- RESULTS:END -->

**What didn't work / lessons:**
- Earlier Spark/DuckDB schema mismatch around `typical_price` was fixed by unifying the staging contract.
- Single-date Airflow container runs take `47.6s–58.3s` end-to-end on local Docker (unsuitable for intraday tick streaming).

## Project limitations

- **Local-only orchestration:** Uses LocalStack S3 and local DuckDB; not deployed to managed cloud object storage/warehouse.
- **No automated alerting or lineage UI:** dbt test failures only surface in logs unless wired to Slack/PagerDuty.

## Possible upgrades

1. **Extend backfill to 5–10 years** and add corporate-action / split reconciliation checks.
2. **Real cloud deployment:** Swap LocalStack S3 for real S3/GCS and add MotherDuck or Postgres serving.
3. **Add `GREAT_EXPECTATIONS` / anomaly alerts** on sudden volume drops or stale ticker feeds.
4. **Add REST/FastAPI read layer** over `mart_nsei_rolling_metrics` for downstream notebooks and dashboards.
5. **Expand ticker universe** to full Nifty 50 / Nifty 500 with sector-membership history (avoiding survivorship bias).

## License

[MIT License](LICENSE). Research and engineering portfolio project only.
