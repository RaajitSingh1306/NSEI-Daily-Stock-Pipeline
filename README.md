# NSEI Daily Stock Pipeline — Financial Data Lakehouse & Feature Store

[![Data Pipeline](https://img.shields.io/badge/Orchestrator-Apache%20Airflow-017CEE)](#3-system-architecture)
[![Distributed ETL](https://img.shields.io/badge/ETL-PySpark%20%7C%20Parquet-E25A1C)](#4-tech-stack--libraries)
[![Data Warehouse](https://img.shields.io/badge/Warehouse-DuckDB-FFF000)](#8-results--evaluation)
[![Transformations](https://img.shields.io/badge/Transformations-dbt%20Core-FF694B)](#6-step-by-step-pipeline)
[![Object Storage](https://img.shields.io/badge/Object%20Storage-LocalStack%20S3-0052CC)](#5-data)
[![Containers](https://img.shields.io/badge/Containers-Docker%20Compose-2496ED)](#10-getting-started)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](#16-license--disclaimer)

A containerised local financial data-engineering pipeline (Airflow + PySpark + LocalStack S3 + DuckDB + dbt Core) that ingests daily market data for **30 National Stock Exchange of India (NSE) symbols (configurable)**, stores raw Parquet in LocalStack S3, executes PySpark transformations, loads cleaned datasets into DuckDB, and models dimensional feature marts with **dbt Core**. Every warehouse and dbt metric in Section 8 is generated from `results/nsei_run_facts.json` via `scripts/render_readme.py`.

---

## Quick Start & Repo Layout

### Quick Start (Offline Verification)

```bash
pip install -r requirements.txt pytest
python scripts/render_readme.py --check
python -m pytest -q
```

### Quick Start (Full Local Stack)

```bash
mkdir -p logs
cd docker && docker compose up -d && cd ..
# Airflow UI: http://localhost:8080 (admin / admin) -> trigger nsei_daily_pipeline
```

### Repo Layout

- `dags/` — Airflow DAG (`nsei_pipeline_dag.py`)
- `spark_jobs/` — PySpark transform (`transform_nsei.py`) and trading calendar (`nsei_utils.py`)
- `dbt_project/` — Staging views, marts, seeds, and dbt schema tests
- `scripts/` — Host backfill, facts harvesting, and README sync/check scripts
- `notebooks/` — DuckDB demo script and generated rolling-volatility plot
- `docker/` — Custom Airflow + Spark image, Compose stack, and LocalStack init
- `tests/` — Offline pytest verification suite
- `warehouse/` / `results/` — Committed DuckDB warehouse and harvested run facts JSON

---

## Table of Contents

- [1. What This Project Does](#1-what-this-project-does)
- [2. Why It Was Built](#2-why-it-was-built)
- [3. System Architecture](#3-system-architecture)
- [4. Tech Stack & Libraries](#4-tech-stack--libraries)
- [5. Data](#5-data)
- [6. Step-by-Step Pipeline](#6-step-by-step-pipeline)
- [7. Problems Faced & How We Solved Them](#7-problems-faced--how-we-solved-them)
- [8. Results & Evaluation](#8-results--evaluation)
- [9. Project Structure](#9-project-structure)
- [10. Getting Started](#10-getting-started)
- [11. Warehouse Queries & Inspection](#11-warehouse-queries--inspection)
- [12. Deployment & Troubleshooting](#12-deployment--troubleshooting)
- [13. Connected Portfolio Projects](#13-connected-portfolio-projects)
- [14. Limitations & Known Issues](#14-limitations--known-issues)
- [15. Roadmap / Future Expansion](#15-roadmap--future-expansion)
- [16. License & Disclaimer](#16-license--disclaimer)

---

## 1. What This Project Does

The automated daily lakehouse handles the complete lifecycle of financial time-series data:

- **Market Holiday Gating**: `check_market_day` checks `spark_jobs.nsei_utils.is_trading_day` (`exchange_calendars` `XBOM` with static `_NSE_HOLIDAYS` fallback) and skips weekends and NSE market holidays.
- **Raw Lake Ingestion (Airflow + S3)**: Pulls daily OHLCV records for 30 tickers (default `nsei_symbols`) and stores raw compressed Parquet files into S3 partitioned by `date=YYYY-MM-DD/symbol=XYZ/`.
- **Pre-Spark Data Quality Gate**: `validate_raw_data` checks nulls, high < low and non-positive close and logs the issues; it fails the run if a file cannot be read. It does not move rows. The Spark job quarantines bad rows (next item).
- **Distributed Transformations (PySpark)**: Computes typical price (`(high + low + close) / 3`), daily return, intraday price range %, gap %, and green candle flags; writes clean partitioned Parquet to the processed layer and appends bad rows to `processed/nsei/daily/_quarantine/date=YYYY-MM-DD/`.
- **Vectorized Analytical Loading (DuckDB)**: Copies processed Parquet batches into DuckDB using high-throughput `httpfs` S3 streaming.
- **Data Modeling & Feature Store (dbt Core)**: Builds staging views and physical dimensional marts:
  - `mart_nsei_rolling_metrics`: 5d, 10d, and 20d rolling returns, rolling volatility, Sharpe ratio, and drawdown from rolling highs.
  - `mart_sector_performance`: Cross-sectional sector return aggregation, market breadth %, and daily sector momentum ranking.
- **Automated Testing & Notifications**: Executes dbt staging + mart tests (composite key uniqueness, seed referential integrity, accepted regime/trend values, and numeric bounds) plus offline `pytest` verification.

---

## 2. Why It Was Built

- **Decoupling ETL from Machine Learning**: Separates market data ingestion and cleaning from downstream analytical modeling by materializing typed, tested tables in DuckDB.
- **Guaranteed Idempotency & Replayability**: Financial pipelines must support historical backfills and network retries gracefully. Every stage uses atomic partition replacement (`DELETE + INSERT` keyed on `trade_date`), ensuring zero duplicate records upon re-execution.
- **Local Cloud Parity**: Utilizes LocalStack to emulate AWS S3 locally inside Docker, allowing rigorous distributed testing of Spark and cloud storage patterns without incurring cloud billing.

---

## 3. System Architecture

```text
┌────────────────────────────────────────────────────────────────────────┐
│                        MARKET DATA SOURCE                              │
│                                                                        │
│   NSE Equities / Yahoo Finance API (30 Ticker Symbols)                 │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼ (Airflow DAG: check_market_day ──► ingest_nsei_data)
┌────────────────────────────────────────────────────────────────────────┐
│                    LOCALSTACK S3 RAW LANDING LAYER                     │
│                                                                        │
│   s3://nsei-datalake/raw/nsei/daily/date=YYYY-MM-DD/symbol=XYZ/        │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼ (Airflow: validate_raw_data)
┌────────────────────────────────────────────────────────────────────────┐
│                        DATA QUALITY GATE                               │
│                                                                        │
│   Log-only checks; read errors fail the task                           │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼ (Airflow: spark_transform)
┌────────────────────────────────────────────────────────────────────────┐
│                    PYSPARK DISTRIBUTED TRANSFORM                       │
│                       (spark_jobs/transform_nsei.py)                   │
│                                                                        │
│   - typical_price, daily return, dollar volume, intraday range %, gap % │
│   - Writes to s3://nsei-datalake/processed/nsei/daily/                 │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼ (Airflow: load_to_duckdb)
┌────────────────────────────────────────────────────────────────────────┐
│                     DUCKDB ANALYTICAL WAREHOUSE                        │
│                       (/opt/warehouse/nsei.duckdb)                     │
│                                                                        │
│   Vectorized Parquet ingestion via httpfs extension                    │
└───────────────────────────────────┬────────────────────────────────────┘
                                    │
                                    ▼ (Airflow: dbt_seed ──► dbt_run ──► dbt_test)
┌────────────────────────────────────────────────────────────────────────┐
│                        DBT CORE SEMANTIC LAYER                         │
│                                                                        │
│   ├── main_staging.stg_nsei_daily (Type-cast clean staging views)       │
│   ├── main_marts.mart_nsei_rolling_metrics                             │
│   └── main_marts.mart_sector_performance   (Cross-Sectional Breadth)   │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 4. Tech Stack & Libraries

| Library / Tool | Version | Purpose | Rationale |
|---|---|---|---|
| **Apache Airflow** | `2.9.1` | Workflow orchestration & scheduling | Industry-standard DAG orchestrator with dependency management, retries, and XComs |
| **Apache Spark (PySpark)** | `3.5.4` | Distributed batch transformation | Scalable processing of columnar Parquet data; handles multi-ticker batch transforms |
| **DuckDB** | `1.2.2` | Analytical warehouse engine | Embedded OLAP engine with vectorized execution, fast Parquet reads, and zero server overhead |
| **dbt Core** | `1.12.7` (dbt-duckdb 1.9.6) | Semantic data modeling & testing | Version-controlled SQL modeling, dependency graphs (DAGs), and automated testing |
| **LocalStack** | `3.4` | Local AWS S3 emulation | Full AWS S3 API fidelity in local Docker without cloud costs |
| **Docker Compose** | v2 (`docker compose`) | Containerized infrastructure | One-click reproducibility of Airflow, Postgres, LocalStack, and shared volumes |
| **yfinance** | `1.8.0` | Market data ingestion | Access to NSE symbols with split and dividend adjustments |
| **boto3** | `1.43.117` | S3 client SDK | Object creation and bucket management (raw landing writes) |
| **pyarrow** | `14.0.2` | Parquet serialization | High-speed columnar serialization with Snappy compression |

The table lists the pinned runtime versions in `requirements.txt` (with `docker/Dockerfile.airflow` pinning `pyspark==3.5.4`, `dbt-duckdb==1.9.6`, and `duckdb==1.2.2`). The host backfill environment recorded in `results/nsei_run_facts.json` ran on Python `3.15.2` with DuckDB `2.0.1` and `dbt-duckdb` `1.11.1`.

---

## 5. Data

- **Universe**: 30 NSE large-cap symbols by default (Airflow variable `nsei_symbols`, matching `seeds/seed_symbol_metadata.csv`).
- **Grain**: Daily EOD trading sessions (~250 trading days/year).
- **Format**: Partitioned Apache Parquet with Snappy compression.
- **S3 Bucket Structure**:
  - `s3://nsei-datalake/raw/nsei/daily/date=YYYY-MM-DD/symbol=XYZ/` (7 raw OHLCV columns + ingestion timestamps).
  - `s3://nsei-datalake/processed/nsei/daily/date=YYYY-MM-DD/symbol=XYZ/` (16 columns: OHLCV, prev_close, daily_return, typical_price, dollar_volume, intraday_range_pct, gap_pct, is_green, ingested_at, processed_at; `symbol` is also the partition key).
  - `s3://nsei-datalake/quarantine/` (reserved and empty: only a `.keep` marker). Spark writes bad rows to `processed/nsei/daily/_quarantine/date=YYYY-MM-DD/`.
- **Dimension Data**: `seeds/seed_symbol_metadata.csv` mapping symbols to industry, sector, and market cap tiers.

---

## 6. Step-by-Step Pipeline

1. **`check_market_day` (BranchPythonOperator)**: Calls `spark_jobs.nsei_utils.is_trading_day(ds)` and routes weekends/NSE holidays to `skip_non_trading_day`.
2. **`ingest_nsei_data` (PythonOperator)**: Queries Yahoo Finance for the configured symbols (30 by default); writes raw partitioned Parquet directly to LocalStack S3 (`raw/` prefix).
3. **`validate_raw_data` (PythonOperator)**: Reads each raw file and checks null OHLCV values, high < low and non-positive close; logs data issues as warnings and fails the task if a file cannot be read.
4. **`spark_transform` (BashOperator / PySpark)**: Executes `transform_nsei.py` to calculate typical price, returns, range %, gap %, and green candle indicators (reads a 7-calendar-day lookback so a Monday's `prev_close` is Friday's close); writes partitioned Parquet to `processed/` prefix; rows with null close/volume, high < low or close <= 0 are appended to `processed/nsei/daily/_quarantine/`.
5. **`load_to_duckdb` (PythonOperator)**: Connects to DuckDB via `httpfs` extension; reads processed Parquet from LocalStack S3 into raw warehouse tables.
6. **`dbt_seed` (PythonOperator)**: Loads static symbol sector metadata dimension table (`seed_symbol_metadata`).
7. **`dbt_run` (PythonOperator)**: Builds staging views (`stg_nsei_daily`) and physical marts (`mart_nsei_rolling_metrics`, `mart_sector_performance`).
8. **`dbt_test` (PythonOperator)**: Executes staging and mart dbt tests (see Section 8).
9. **`send_pipeline_summary` (PythonOperator)**: Logs execution telemetry and metrics to XCom for alerting.

---

## 7. Problems Faced & How We Solved Them

| Problem | Impact | How We Got Around It |
|---|---|---|
| **DuckDB `httpfs` couldn't connect to LocalStack S3** | `load_to_duckdb` task failed with S3 endpoint read errors because DuckDB defaults to public AWS endpoints | Added explicit S3 endpoint overrides in the DAG: `SET s3_endpoint='localstack:4566'; SET s3_use_ssl=false;` to redirect DuckDB's httpfs extension directly to the local emulated S3 container |
| **dbt `mart_sector_performance` failed** on missing seed table | Mart SQL model referenced `seed_symbol_metadata` which had not been loaded into DuckDB yet, causing referential integrity failures | Added `dbt_seed` as an explicit upstream Airflow DAG task before `dbt_run`, ensuring dimension metadata exists before mart materialization |
| **Airflow metadata DB race condition** on first boot | `airflow-webserver` started before `airflow-init` completed creating the admin user and migrating the Postgres schema, causing container crash loops | Configured `depends_on` and health check exit conditions in `docker-compose.yml` so the webserver and scheduler strictly wait for the init container to finish with exit code 0 |
| **Spark JVM memory exhaustion** inside Docker | PySpark default JVM memory allocations exceeded the 4GB local Docker memory limit, triggering out-of-memory (OOM) container kills | Configured Spark in `local[*]` mode with adaptive query execution (`spark.sql.adaptive.enabled=true`) and Snappy-compressed Parquet to keep memory footprint low |
| **Data duplication on re-runs / backfills** | Re-triggering the DAG for the same date inserted duplicate rows into DuckDB warehouse tables | Implemented **atomic partition replacement** — every loading and staging stage uses `DELETE + INSERT` keyed strictly on `trade_date`, making all tasks strictly idempotent |
| **Zero-price and null anomalies** in raw yfinance data | Tickers occasionally returned `0.0` close prices or `NaN` volume during market holidays or ticker renames | Added a **pre-Spark data quality check** (`validate_raw_data`) that logs invalid records, and a Spark quarantine step that moves rows with null close/volume, high < low or close <= 0 to `processed/nsei/daily/_quarantine/` before transformation |
| **Spark could not start in the Airflow image** | `spark-submit` failed with `JAVA_HOME is not set`; the base image has no JVM | `docker/Dockerfile.airflow` installs OpenJDK 17 and procps; pip packages and Spark jars are baked into the image |
| **Parquet nanosecond timestamps unreadable by Spark 3.5** | Spark failed with `Illegal Parquet type: INT64 (TIMESTAMP(NANOS,false))` | Ingest writes `coerce_timestamps="us"` |
| **Monday `prev_close` wrong** | A one-row lookback across a weekend gives a null or stale previous close on Mondays | 7-calendar-day lookback; verified: all 10 Monday rows carry Friday's close as `prev_close` |
| **LocalStack bucket never created** | `NoSuchBucket`: `localstack_init.sh` had CRLF line endings and failed in the Linux container | `.gitattributes` forces LF for `*.sh` |
| **boto3 checksum errors against LocalStack 3.4** | Every raw file failed validation with a checksum mismatch | `AWS_REQUEST_CHECKSUM_CALCULATION` and `AWS_RESPONSE_CHECKSUM_VALIDATION` set to `when_required`; validation now reports 0 issues |
| **dbt tests failed with `'dbt_utils' is undefined`** | The package was used but never declared | `packages.yml` plus lockfile; the DAG runs `dbt deps` when the package is missing |
| **Every container start re-downloaded pyspark (317 MB)** | Installs ran in the container start command | Moved into the image build |

---

## 8. Results & Evaluation

<!-- RESULTS:START -->
### Verified warehouse & dbt run (`results/nsei_run_facts.json`)

Every number in this section is generated from `results/nsei_run_facts.json` (harvested `2026-12-13T15:40:29+00:00`, Python `3.15.2`, DuckDB `2.0.1`, dbt-core `1.12.7`, dbt-duckdb `1.11.1`). Scope: **30 NSE symbols**, **264 trading sessions** (`2025-11-17` to `2026-12-11`), **7,920 daily OHLCV rows**.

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

### Container pipeline runtime (seconds, single-date Airflow runs)

Task time is the difference between consecutive task end times in the Airflow metadata DB from the single-node Docker verification runs:

| Task | 2025-04-25 | 2025-04-28 |
|---|:---:|:---:|
| `ingest_nsei_data` | 3.6 | 2.8 |
| `validate_raw_data` | 0.7 | 0.8 |
| `spark_transform` | 22.7 | 21.3 |
| `load_to_duckdb` | 0.3 | 0.3 |
| `dbt_seed` | 6.9 | 21.1 |
| `dbt_run` | 6.3 | 5.9 |
| `dbt_test` | 7.0 | 6.1 |
| `send_pipeline_summary` | 0.1 | 0.0 |
| **Total** | **47.6** | **58.3** |

### Verify & Test (Offline CI)

GitHub Actions CI (`.github/workflows/ci.yml`) and `fresh_clone_test.sh` run the 4 offline unit & warehouse-integrity tests in `tests/test_nsei_pipeline.py` (holiday gate, feature transform + quarantine, committed DuckDB schema/marts, and `results/nsei_run_facts.json` sync):

```bash
pip install -r requirements.txt pytest
python scripts/render_readme.py --check
python -m pytest -q
```

### Reproduce the numbers

```bash
# Vectorized 30-symbol 1-year backfill + dbt build & tests + facts harvest + demo plot:
python scripts/backfill_duckdb.py
python scripts/render_readme.py --check
python -m pytest -q

# Or inside the full Docker + Airflow + LocalStack + Spark stack:
cd docker && docker compose up -d && cd ..
docker exec docker-airflow-scheduler-1 airflow dags test nsei_daily_pipeline 2025-04-25
docker exec docker-airflow-scheduler-1 airflow dags test nsei_daily_pipeline 2025-04-28
docker exec -i docker-airflow-scheduler-1 python - < scripts/harvest_run_facts.py > results/nsei_run_facts.json
```

---

## 9. Project Structure

```text
NSEI-Daily-Stock-Pipeline/
├── .github/workflows/
│   └── ci.yml                       # Offline verification & pytest CI
├── dags/
│   └── nsei_pipeline_dag.py         # Master Airflow orchestration DAG
├── spark_jobs/
│   ├── transform_nsei.py            # PySpark distributed ETL job
│   └── nsei_utils.py                # Shared trading calendar & schema validator
├── dbt_project/
│   ├── dbt_project.yml              # dbt project configuration
│   ├── profiles.yml                 # DuckDB connection profile
│   ├── packages.yml                 # dbt_utils dependency declaration
│   ├── seeds/
│   │   └── seed_symbol_metadata.csv # Symbol sector & industry mappings
│   └── models/
│       ├── staging/
│       │   ├── stg_nsei_daily.sql   # Staging view on raw DuckDB table
│       │   └── schema.yml           # Staging tests & documentation
│       └── marts/
│           ├── mart_nsei_rolling_metrics.sql # Rolling features & Sharpe
│           ├── mart_sector_performance.sql   # Sector breadth & rank
│           └── schema.yml           # Mart tests & documentation
├── docker/
│   ├── Dockerfile.airflow           # Custom Airflow + Java 17 + Spark image
│   ├── docker-compose.yml           # Multi-container orchestration
│   └── localstack_init.sh           # S3 bucket creation script
├── scripts/
│   ├── backfill_duckdb.py           # Vectorized host backfill + dbt runner
│   ├── harvest_run_facts.py         # Harvests DuckDB & dbt facts to JSON
│   └── render_readme.py             # Syncs/checks README.md against facts
├── tests/
│   └── test_nsei_pipeline.py        # 4 offline pytest checks
├── results/
│   └── nsei_run_facts.json          # Harvested warehouse & dbt metrics
├── warehouse/
│   └── nsei.duckdb                  # Committed DuckDB analytical warehouse
├── notebooks/
│   ├── demo.py                      # DuckDB querying demo script
│   └── rolling_vol_demo.png         # Generated rolling volatility plot
├── fresh_clone_test.sh              # Clean-clone verification script
├── requirements.txt                 # Pinned pipeline dependencies
├── LICENSE                          # MIT License
└── README.md                        # Project documentation
```

---

## 10. Getting Started

### Prerequisites

- **Docker Desktop** installed and running (allocate at least 4 GB RAM).
- **Git** command-line tools.

### Step 1: Directory Initialization

From the project root, create host volume folders (mounted in `docker-compose.yml`; creating them beforehand prevents Docker from initializing them as root-owned and blocking Airflow log writes):

```bash
git clone https://github.com/RaajitSingh1306/NSEI-Daily-Stock-Pipeline.git
cd NSEI-Daily-Stock-Pipeline
mkdir -p logs
```

### Step 2: Start the Docker Stack

Navigate to `docker/` and start the services:

```bash
cd docker
docker compose up -d
```

This starts 5 containers (first build installs OpenJDK 17, pip packages, and Spark jars as a one-time image build cost; subsequent starts take seconds):

| Container | Purpose | Port |
|---|---|---|
| `postgres` | Airflow metadata DB | internal |
| `airflow-init` | One-time DB migration + admin user creation | — |
| `airflow-webserver` | Airflow Web UI | `8080` |
| `airflow-scheduler` | Runs DAGs on schedule (`AIRFLOW_VAR_SPARK_MASTER=local[*]`) | — |
| `localstack` | AWS S3 emulation (no AWS account needed) | `4566` |

Wait ~30 seconds for `airflow-init` to complete and verify setup:

```bash
docker compose logs airflow-init | tail -5
# Expect: "Admin user admin created"
```

### Step 3: Access Airflow Web UI

Open your browser:
- **URL**: `http://localhost:8080`
- **Username**: `admin`
- **Password**: `admin`

You will see `nsei_daily_pipeline` listed (paused initially).

### Step 4: Trigger Pipeline & Backfills

**Via Web UI:** Click `nsei_daily_pipeline` → click ▶ (**Trigger DAG w/ config**) → leave config as `{}` → click **Trigger**. UI runs use today's logical `ds` (`--conf` cannot override `ds`). In Graph view, watch:
`check_market_day → ingest_nsei_data → validate_raw_data → spark_transform → load_to_duckdb → dbt_seed → dbt_run → dbt_test → send_pipeline_summary`.

**Via CLI (for a specific past date):**
```bash
docker compose ps   # verify scheduler container name
docker exec -it docker-airflow-scheduler-1 \
  airflow dags trigger nsei_daily_pipeline -e 2025-04-24
```

**Historical date-range backfill (idempotent — safe to re-run any range):**
```bash
docker exec -it docker-airflow-scheduler-1 \
  airflow dags backfill nsei_daily_pipeline \
  --start-date 2025-01-01 \
  --end-date 2025-04-01
```

---

## 11. Warehouse Queries & Inspection

Query raw, staging, and mart layers in DuckDB directly inside the scheduler container:

```bash
docker exec -it docker-airflow-scheduler-1 python3 -c "
import duckdb
con = duckdb.connect('/opt/warehouse/nsei.duckdb')

print('--- Raw & Staging Samples ---')
print(con.execute('SELECT * FROM raw.nsei_daily LIMIT 5').df())
print(con.execute('SELECT * FROM main_staging.stg_nsei_daily LIMIT 5').df())

print('\n--- ML Feature Store Mart Sample ---')
print(con.execute('''
    SELECT symbol, trade_date, vol_regime, sharpe_20d, drawdown_from_20d_high
    FROM main_marts.mart_nsei_rolling_metrics
    ORDER BY trade_date DESC, symbol
    LIMIT 5
''').df())

print('\n--- Sector Performance Mart Sample ---')
print(con.execute('''
    SELECT trade_date, sector, sector_return, breadth_pct, daily_rank
    FROM main_marts.mart_sector_performance
    ORDER BY trade_date DESC, daily_rank
    LIMIT 5
''').df())
"
```

To run `notebooks/demo.py` on the host, run `python notebooks/demo.py` against the mounted `warehouse/nsei.duckdb` (requires `duckdb`, `pandas`, and `matplotlib` on the host).

Inspect objects in LocalStack S3:

```bash
docker exec -it docker-localstack-1 \
  awslocal s3 ls s3://nsei-datalake/raw/nsei/daily/ --recursive
```

---

## 12. Deployment & Troubleshooting

- **Infrastructure Teardown**:
  ```bash
  cd docker
  docker compose down      # Preserves database state and S3 data
  docker compose down -v   # Complete clean wipe (deletes all volumes)
  ```
- **Troubleshooting Runbook**:
  - **`airflow-init` keeps restarting**: Inspect `docker compose logs airflow-init` (typically a network timeout during package fetch; increase `--timeout 120` on pip install if rebuilding on a slow connection).
  - **`spark_transform` fails with `spark-submit not found`**: Check `docker exec docker-airflow-scheduler-1 which spark-submit`; rebuild image or run `pip install pyspark` inside the container.
  - **`load_to_duckdb` fails with S3 read error**: Confirm `nsei_pipeline_dag.py` sets `SET s3_endpoint='localstack:4566'; SET s3_use_ssl=false;` so DuckDB `httpfs` targets LocalStack rather than AWS.
  - **`dbt_run` fails with `profile not found`**: Verify `./dbt_project/profiles.yml` is mounted at `/opt/dbt/profiles.yml` (`docker exec docker-airflow-scheduler-1 cat /opt/dbt/profiles.yml`).
  - **`mart_sector_performance` fails with `seed_symbol_metadata not found`**: Seed dimension metadata explicitly via `docker exec -it docker-airflow-scheduler-1 bash -c "cd /opt/nsei_pipeline/dbt_project && dbt seed --profiles-dir /opt/dbt"`.
- **Cloud Migration**: Replace LocalStack with AWS S3, PySpark with AWS EMR Serverless, and DuckDB with Snowflake or Amazon Redshift.

---

## 13. Connected Portfolio Projects

- [Volatility Intelligence Platform](https://github.com/RaajitSingh1306/volatility-intelligence-platform)
- [Nifty Sector Rotation](https://github.com/RaajitSingh1306/Nifty-Sector-Rotation)

---

## 14. Limitations & Known Issues

- **Upstream Data Dependency**: Relies on Yahoo Finance via `yfinance`, which is subject to rate-limiting and intermittent ticker throttling.
- **LocalStack S3 Emulation**: Storage runs in local Docker LocalStack; not yet provisioned via Terraform on production AWS IAM and managed S3.
- **Full Partition Replacement**: While backfills are idempotent via atomic partition replacement, the pipeline does not implement Change Data Capture (CDC) for intraday adjustments.
- **Daily Grain Only**: Data is processed at daily close granularity; intraday tick feeds and order books are not supported.
- **Single-Node Spark**: PySpark executes in local containerized mode (`local[*]`) rather than across an elastic multi-node Spark cluster.
- **Static Holiday Fallback**: When `exchange_calendars` lacks future NSE schedules, `is_trading_day` falls back to static `_NSE_HOLIDAYS` and standard weekday checks.

---

## 15. Roadmap / Future Expansion

- [ ] **Direct Exchange API Ingestion**: Integrate Zerodha Kite Connect or NSE official data feeds for authoritative exchange tick/EOD files.
- [ ] **Cloud Terraform IaC**: Add Terraform scripts for automated cloud provisioning (EMR Serverless, S3, RDS Postgres for Airflow metastore).
- [ ] **CI/CD Data Testing Gate**: Extend `.github/workflows/ci.yml` (which currently runs `render_readme.py --check` and the 4 offline `pytest` checks) to also execute live `dbt test` and Great Expectations validation.
- [ ] **Intraday 5-Minute Mart**: Introduce intraday interval aggregation models for real-time volatility tracking during active trading hours.
- [ ] **Automated Backfill Sensor**: Add an Airflow sensor to automatically detect missing historical partitions and trigger self-healing backfills.

---

## 16. License & Disclaimer

### License
This project is licensed under the [MIT License](LICENSE).

### Disclaimer
This system is built for data engineering research and financial feature store demonstration. It does not constitute investment advice.
