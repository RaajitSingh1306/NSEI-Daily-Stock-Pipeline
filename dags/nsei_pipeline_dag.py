"""
NSEI Daily Stock Pipeline
Ingests NSEI OHLCV data -> S3 (raw) -> PySpark transform -> S3 (processed) -> DuckDB -> dbt
Schedule: 18:30 IST Mon-Fri (13:00 UTC)
"""

from datetime import datetime, timedelta
import logging
import os

from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

logger = logging.getLogger(__name__)

DEFAULT_30_SYMBOLS = (
    "RELIANCE,TCS,HDFCBANK,INFY,ICICIBANK,SBIN,BAJFINANCE,LT,HINDUNILVR,KOTAKBANK,"
    "AXISBANK,BHARTIARTL,ITC,MARUTI,TITAN,SUNPHARMA,ULTRACEMCO,WIPRO,HCLTECH,TECHM,"
    "ONGC,NTPC,POWERGRID,COALINDIA,BAJAJFINSV,NESTLEIND,JSWSTEEL,EICHERMOT,ADANIENT,ASIANPAINT"
)

DEFAULT_ARGS = {
    "owner": "raajit",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}

S3_BUCKET = Variable.get("nsei_s3_bucket", default_var="nsei-datalake")
S3_RAW_PREFIX = "raw/nsei/daily"
S3_PROCESSED_PREFIX = "processed/nsei/daily"
DUCKDB_PATH = Variable.get("duckdb_path", default_var="/opt/warehouse/nsei.duckdb")
SYMBOLS_STR = Variable.get("nsei_symbols", default_var=DEFAULT_30_SYMBOLS)
SPARK_MASTER = Variable.get("spark_master", default_var="local[*]")

S3_ENDPOINT_URL = os.environ.get("AWS_ENDPOINT_URL", "http://localstack:4566")
S3_REGION = os.environ.get("AWS_DEFAULT_REGION", "ap-south-1")
S3_ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "test")
S3_SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "test")

DBT_PROJECT_DIR = "/opt/nsei_pipeline/dbt_project"
DBT_PROFILES_DIR = "/opt/dbt"

RAW_COLUMNS = (
    "symbol, trade_date, open, high, low, close, volume, prev_close, "
    "daily_return, typical_price, dollar_volume, intraday_range_pct, "
    "gap_pct, is_green, ingested_at, processed_at, pipeline_run_id"
)


def check_market_day(**context) -> str:
    """Branch to ingestion on NSE trading days, otherwise skip."""
    import sys
    if "/opt/nsei_pipeline" not in sys.path:
        sys.path.insert(0, "/opt/nsei_pipeline")
    from spark_jobs.nsei_utils import is_trading_day

    execution_date = context["ds"]
    if is_trading_day(execution_date):
        return "ingest_nsei_data"
    logger.info("%s is not a trading day — skipping", execution_date)
    return "skip_non_trading_day"


def ingest_nsei_data(**context):
    """Download daily OHLCV via yfinance and upload raw Parquet partitions to S3."""
    import io
    from datetime import timezone
    import boto3
    import pyarrow as pa
    import pyarrow.parquet as pq
    import yfinance as yf

    execution_date = context["ds"]
    symbols = [raw_symbol.strip() for raw_symbol in SYMBOLS_STR.split(",") if raw_symbol.strip()]
    end_date = (datetime.strptime(execution_date, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d")

    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        region_name=S3_REGION,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
    )
    ingested, failed = [], []

    for symbol in symbols:
        ticker = f"{symbol}.NS"
        try:
            df = yf.download(ticker, start=execution_date, end=end_date, interval="1d", progress=False, auto_adjust=True)
            if df.empty:
                logger.warning("No data for %s on %s", symbol, execution_date)
                failed.append(symbol)
                continue

            df = df.reset_index()
            df.columns = [
                str(col[0]).lower().replace(" ", "_") if isinstance(col, tuple) else str(col).lower().replace(" ", "_")
                for col in df.columns
            ]
            df["symbol"] = symbol
            df["ingested_at"] = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
            df["source"] = "yfinance"

            table = pa.Table.from_pandas(df)
            parquet_buffer = io.BytesIO()
            pq.write_table(table, parquet_buffer, coerce_timestamps="us", allow_truncated_timestamps=True)
            parquet_buffer.seek(0)

            key = f"{S3_RAW_PREFIX}/date={execution_date}/symbol={symbol}/data.parquet"
            s3.put_object(Bucket=S3_BUCKET, Key=key, Body=parquet_buffer.read())
            ingested.append(symbol)
            logger.info("Ingested %s -> s3://%s/%s", symbol, S3_BUCKET, key)
        except Exception as exc:
            logger.error("Failed %s: %s", symbol, exc)
            failed.append(symbol)

    context["ti"].xcom_push(key="ingested_symbols", value=ingested)
    context["ti"].xcom_push(key="failed_symbols", value=failed)

    if not ingested:
        raise ValueError(f"All symbols failed ingestion for {execution_date}")

    logger.info("Ingestion complete: %d ok, %d failed", len(ingested), len(failed))


def validate_raw_data(**context):
    """Run basic OHLCV data-quality checks on raw S3 Parquet files and log issues."""
    import pyarrow.parquet as pq
    import s3fs

    execution_date = context["ds"]
    ingested = context["ti"].xcom_pull(key="ingested_symbols", task_ids="ingest_nsei_data") or []

    s3_fs = s3fs.S3FileSystem(
        key=S3_ACCESS_KEY,
        secret=S3_SECRET_KEY,
        endpoint_url=S3_ENDPOINT_URL,
        client_kwargs={"region_name": S3_REGION},
    )
    issues = []

    for symbol in ingested:
        path = f"{S3_BUCKET}/{S3_RAW_PREFIX}/date={execution_date}/symbol={symbol}/data.parquet"
        try:
            df = pq.read_table(f"s3://{path}", filesystem=s3_fs).to_pandas()
            if len(df) == 0:
                issues.append(f"{symbol}: empty file")
                continue
            nulls = df[["open", "high", "low", "close", "volume"]].isnull().sum().sum()
            if nulls > 0:
                issues.append(f"{symbol}: {nulls} null OHLCV values")
            if (df["high"] < df["low"]).any():
                issues.append(f"{symbol}: high < low anomaly")
            if (df["close"] <= 0).any():
                issues.append(f"{symbol}: non-positive close price")
        except Exception as exc:
            issues.append(f"{symbol}: validation error — {exc}")

    if issues:
        logger.warning("DQ issues: %s", issues)

    context["ti"].xcom_push(key="dq_issues", value=issues)
    tool_errors = [issue for issue in issues if "validation error" in issue]
    if tool_errors:
        raise RuntimeError(f"validate_raw_data could not read {len(tool_errors)} file(s): {tool_errors[:3]}")
    logger.info("Validation complete — %d issue(s)", len(issues))


def ensure_raw_schema(conn):
    """Create raw.nsei_daily or migrate legacy vwap column to typical_price."""
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw;")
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
    existing_columns = {
        row[0]
        for row in conn.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema='raw' AND table_name='nsei_daily'"
        ).fetchall()
    }
    if "vwap" in existing_columns and "typical_price" not in existing_columns:
        conn.execute("ALTER TABLE raw.nsei_daily RENAME COLUMN vwap TO typical_price;")


def load_to_duckdb(**context):
    """Replace the execution date's partition in raw.nsei_daily from processed S3 Parquet."""
    import duckdb

    execution_date = context["ds"]
    conn = duckdb.connect(DUCKDB_PATH)

    conn.execute("INSTALL httpfs; LOAD httpfs;")
    conn.execute("INSTALL parquet; LOAD parquet;")

    host_port = S3_ENDPOINT_URL.replace("http://", "").replace("https://", "")
    use_ssl = "true" if S3_ENDPOINT_URL.startswith("https://") else "false"
    conn.execute(
        f"""
        SET s3_region='{S3_REGION}';
        SET s3_endpoint='{host_port}';
        SET s3_use_ssl={use_ssl};
        SET s3_url_style='path';
        SET s3_access_key_id='{S3_ACCESS_KEY}';
        SET s3_secret_access_key='{S3_SECRET_KEY}';
        """
    )

    ensure_raw_schema(conn)

    processed_path = f"s3://{S3_BUCKET}/{S3_PROCESSED_PREFIX}/date={execution_date}/**/*.parquet"
    conn.execute("DELETE FROM raw.nsei_daily WHERE trade_date = ?", [execution_date])
    conn.execute(
        f"""
        INSERT INTO raw.nsei_daily ({RAW_COLUMNS})
        SELECT
            symbol,
            trade_date::DATE,
            open::DOUBLE,
            high::DOUBLE,
            low::DOUBLE,
            close::DOUBLE,
            volume::BIGINT,
            prev_close::DOUBLE,
            daily_return::DOUBLE,
            typical_price::DOUBLE,
            dollar_volume::DOUBLE,
            intraday_range_pct::DOUBLE,
            gap_pct::DOUBLE,
            is_green::BOOLEAN,
            ingested_at::TIMESTAMP,
            processed_at::TIMESTAMP,
            '{context["run_id"]}' AS pipeline_run_id
        FROM read_parquet('{processed_path}', hive_partitioning=true)
        """
    )

    row_count = conn.execute("SELECT COUNT(*) FROM raw.nsei_daily WHERE trade_date = ?", [execution_date]).fetchone()[0]
    conn.close()
    logger.info("Loaded %d rows to DuckDB for %s", row_count, execution_date)

    if row_count == 0:
        raise ValueError(f"DuckDB load produced 0 rows for {execution_date}")


def run_dbt_seed(**context):
    """Install dbt packages if missing and load dbt seed tables."""
    import subprocess
    if not os.path.isdir(os.path.join(DBT_PROJECT_DIR, "dbt_packages", "dbt_utils")):
        deps = subprocess.run(
            ["dbt", "deps", "--profiles-dir", DBT_PROFILES_DIR, "--project-dir", DBT_PROJECT_DIR],
            capture_output=True,
            text=True,
        )
        logger.info(deps.stdout)
        if deps.returncode != 0:
            raise RuntimeError(f"dbt deps failed:\n{deps.stdout[-3000:]}\n{deps.stderr}")
    result = subprocess.run(
        ["dbt", "seed", "--profiles-dir", DBT_PROFILES_DIR, "--project-dir", DBT_PROJECT_DIR],
        capture_output=True,
        text=True,
    )
    logger.info(result.stdout)
    if result.returncode != 0:
        raise RuntimeError(f"dbt seed failed:\n{result.stdout[-3000:]}\n{result.stderr}")


def run_dbt_models(**context):
    """Execute dbt run for the current Airflow execution date."""
    import subprocess
    execution_date = context["ds"]
    result = subprocess.run(
        [
            "dbt",
            "run",
            "--profiles-dir",
            DBT_PROFILES_DIR,
            "--project-dir",
            DBT_PROJECT_DIR,
            "--vars",
            f"{{run_date: '{execution_date}'}}",
        ],
        capture_output=True,
        text=True,
    )
    logger.info(result.stdout)
    if result.returncode != 0:
        raise RuntimeError(f"dbt run failed:\n{result.stdout[-3000:]}\n{result.stderr}")


def run_dbt_tests(**context):
    """Execute dbt data-quality and schema tests."""
    import subprocess
    result = subprocess.run(
        ["dbt", "test", "--profiles-dir", DBT_PROFILES_DIR, "--project-dir", DBT_PROJECT_DIR],
        capture_output=True,
        text=True,
    )
    logger.info(result.stdout)
    if result.returncode != 0:
        raise RuntimeError(f"dbt test failed:\n{result.stdout[-3000:]}\n{result.stderr}")


def send_pipeline_summary(**context):
    """Log a compact execution summary from upstream task XCom values."""
    task_instance = context["ti"]
    ingested = task_instance.xcom_pull(key="ingested_symbols", task_ids="ingest_nsei_data") or []
    failed = task_instance.xcom_pull(key="failed_symbols", task_ids="ingest_nsei_data") or []
    quality_checks = task_instance.xcom_pull(key="dq_issues", task_ids="validate_raw_data") or []

    summary = (
        f"NSEI Pipeline — {context['ds']}\n"
        f"ok Ingested : {len(ingested)} symbols\n"
        f"err Failed  : {len(failed)} {failed or ''}\n"
        f"warn DQ     : {len(quality_checks)}"
    )
    logger.info("\n%s", summary)


with DAG(
    dag_id="nsei_daily_pipeline",
    default_args=DEFAULT_ARGS,
    description="NSEI OHLCV: yfinance -> S3 -> PySpark -> DuckDB -> dbt",
    schedule_interval="30 13 * * 1-5",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["nsei", "finance", "de-pipeline"],
) as dag:

    check_market = BranchPythonOperator(
        task_id="check_market_day",
        python_callable=check_market_day,
    )

    skip = EmptyOperator(task_id="skip_non_trading_day")

    ingest = PythonOperator(
        task_id="ingest_nsei_data",
        python_callable=ingest_nsei_data,
    )

    validate = PythonOperator(
        task_id="validate_raw_data",
        python_callable=validate_raw_data,
    )

    spark_transform = BashOperator(
        task_id="spark_transform",
        bash_command=(
            'JARS_ARG=""; '
            'if compgen -G "/home/airflow/.ivy2/jars/*.jar" > /dev/null; then '
            '  JARS_ARG="--jars $(echo /home/airflow/.ivy2/jars/*.jar | tr \' \' \',\')"; '
            'else '
            '  JARS_ARG="--packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"; '
            'fi; '
            "spark-submit "
            "--master {{ var.value.spark_master }} "
            "$JARS_ARG "
            "--conf spark.sql.adaptive.enabled=true "
            "--conf spark.sql.adaptive.coalescePartitions.enabled=true "
            f"--conf spark.hadoop.fs.s3a.access.key={S3_ACCESS_KEY} "
            f"--conf spark.hadoop.fs.s3a.secret.key={S3_SECRET_KEY} "
            f"--conf spark.hadoop.fs.s3a.endpoint={S3_ENDPOINT_URL} "
            "--conf spark.hadoop.fs.s3a.path.style.access=true "
            "--conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem "
            "--py-files /opt/nsei_pipeline/spark_jobs/nsei_utils.py "
            "/opt/nsei_pipeline/spark_jobs/transform_nsei.py "
            "--date {{ ds }} "
            f"--s3-endpoint {S3_ENDPOINT_URL} "
            f"--input s3a://{S3_BUCKET}/{S3_RAW_PREFIX} "
            f"--output s3a://{S3_BUCKET}/{S3_PROCESSED_PREFIX}"
        ),
        retries=1,
    )

    load_duckdb = PythonOperator(
        task_id="load_to_duckdb",
        python_callable=load_to_duckdb,
    )

    dbt_seed = PythonOperator(
        task_id="dbt_seed",
        python_callable=run_dbt_seed,
    )

    dbt_run = PythonOperator(
        task_id="dbt_run",
        python_callable=run_dbt_models,
    )

    dbt_test = PythonOperator(
        task_id="dbt_test",
        python_callable=run_dbt_tests,
    )

    notify = PythonOperator(
        task_id="send_pipeline_summary",
        python_callable=send_pipeline_summary,
        trigger_rule="all_done",
    )

    check_market >> [ingest, skip]
    ingest >> validate >> spark_transform >> load_duckdb >> dbt_seed >> dbt_run >> dbt_test >> notify
