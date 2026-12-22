"""Collect facts from the running NSEI stack into one JSON (stdout).
Run inside the scheduler container:  python - < harvest_run_facts.py
Every section is independent; a failure is recorded as an error string."""
import json, os, platform, datetime, collections
from importlib import metadata

DB_PATH = os.environ.get("NSEI_DB", "/opt/warehouse/nsei.duckdb")
RUN_RESULTS_PATH = os.environ.get("NSEI_RUN_RESULTS", "/opt/nsei_pipeline/dbt_project/target/run_results.json")
TASK_ORDER = ["check_market_day", "ingest_nsei_data", "validate_raw_data", "spark_transform",
              "load_to_duckdb", "dbt_seed", "dbt_run", "dbt_test", "send_pipeline_summary"]
report = {"generated_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
          "python": platform.python_version(), "cpu_count_vm": os.cpu_count()}

def section(name):
    """Register a collector function and store its result or error under `name`."""
    def deco(fn):
        try: report[name] = fn()
        except Exception as exc: report[name] = {"error": "%s: %s" % (type(exc).__name__, exc)}
        return fn
    return deco

@section("versions")
def _():
    """Collect installed versions for key pipeline dependencies."""
    package_names = ["apache-airflow", "pyspark", "duckdb", "dbt-core", "dbt-duckdb", "pyarrow",
                     "boto3", "yfinance", "pandas", "s3fs"]
    versions = {}
    for package_name in package_names:
        try: versions[package_name] = metadata.version(package_name)
        except Exception: versions[package_name] = None
    return versions

@section("vm_mem_total_gb")
def _():
    """Read total system memory in GiB from /proc/meminfo."""
    for line in open("/proc/meminfo"):
        if line.startswith("MemTotal"): return round(int(line.split()[1]) / 1048576, 2)

@section("duckdb")
def _():
    """Collect DuckDB table inventory, raw coverage, and mart completeness stats."""
    import duckdb
    conn = duckdb.connect(DB_PATH, read_only=True)
    tables = conn.execute("select table_schema, table_name, table_type from information_schema.tables "
                          "where table_schema not in ('information_schema','pg_catalog') order by 1,2").fetchall()
    result = {"tables": {}}
    for schema_name, table_name, table_type in tables:
        column_count = conn.execute("select count(*) from information_schema.columns where table_schema=? and table_name=?",
                                    [schema_name, table_name]).fetchone()[0]
        row_count = conn.execute('select count(*) from "%s"."%s"' % (schema_name, table_name)).fetchone()[0]
        result["tables"]["%s.%s" % (schema_name, table_name)] = {"type": table_type, "columns": column_count, "rows": row_count}
    summary_row = conn.execute("select count(distinct symbol), min(trade_date), max(trade_date), count(distinct trade_date) "
                               "from raw.nsei_daily").fetchone()
    result["raw_nsei_daily"] = {"symbols": summary_row[0], "first_date": str(summary_row[1]), "last_date": str(summary_row[2]), "dates": summary_row[3]}
    result["raw_rows_per_date"] = {str(trade_date): [row_count, prev_close_count] for trade_date, row_count, prev_close_count in conn.execute(
        "select trade_date, count(*), count(prev_close) from raw.nsei_daily group by 1 order by 1").fetchall()}
    try:
        mart_metrics = conn.execute(
            "select count(*), count(vol_10d), count(vol_20d), count(roc_5d), count(roc_20d), count(sharpe_20d) "
            "from main_marts.mart_nsei_rolling_metrics"
        ).fetchone()
        result["mart_rolling_completeness"] = {
            "total_rows": mart_metrics[0],
            "vol_10d_non_null": mart_metrics[1],
            "vol_20d_non_null": mart_metrics[2],
            "roc_5d_non_null": mart_metrics[3],
            "roc_20d_non_null": mart_metrics[4],
            "sharpe_20d_non_null": mart_metrics[5],
        }
    except Exception:
        pass
    return result

@section("dbt_last_invocation")
def _():
    """Summarize the latest dbt run_results.json artifact."""
    run_results = json.load(open(RUN_RESULTS_PATH))
    status_counts = collections.Counter(item["status"] for item in run_results["results"])
    return {"dbt_version": run_results["metadata"]["dbt_version"], "generated_at": run_results["metadata"]["generated_at"],
            "command": run_results.get("args", {}).get("which"), "n_results": len(run_results["results"]), "status_counts": dict(status_counts),
            "unique_ids": sorted(item["unique_id"] for item in run_results["results"])}

@section("task_timing_seconds")
def _():
    """Compute per-task durations from Airflow metadata DB end timestamps."""
    from airflow import settings
    from sqlalchemy import text
    query = text("select dr.execution_date, ti.task_id, ti.end_date from task_instance ti "
                 "join dag_run dr on ti.dag_id = dr.dag_id and ti.run_id = dr.run_id "
                 "where ti.dag_id = 'nsei_daily_pipeline' and ti.state = 'success' "
                 "order by dr.execution_date, ti.end_date")
    with settings.engine.connect() as conn: rows = conn.execute(query).fetchall()
    runs = collections.defaultdict(dict)
    for execution_date, task, end in rows: runs[str(execution_date)[:10]][task] = end
    result = {}
    for run_date, ends in runs.items():
        prev = None; task_timings = {}
        for task in TASK_ORDER:
            if task in ends and prev is not None: task_timings[task] = round((ends[task] - prev).total_seconds(), 1)
            if task in ends: prev = ends[task]
        if "check_market_day" in ends and "send_pipeline_summary" in ends:
            task_timings["total"] = round((ends["send_pipeline_summary"] - ends["check_market_day"]).total_seconds(), 1)
        result[run_date] = task_timings
    result["_method"] = "difference of consecutive task end_date values (tasks run sequentially)"
    return result

print(json.dumps(report, indent=2, sort_keys=True))
