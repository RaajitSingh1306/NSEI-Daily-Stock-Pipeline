"""Collect facts from the running NSEI stack into one JSON (stdout).
Run inside the scheduler container:  python - < harvest_run_facts.py
Every section is independent; a failure is recorded as an error string."""
import json, os, platform, datetime, collections
from importlib import metadata

DB = os.environ.get("NSEI_DB", "/opt/warehouse/nsei.duckdb")
RR = os.environ.get("NSEI_RUN_RESULTS", "/opt/nsei_pipeline/dbt_project/target/run_results.json")
ORDER = ["check_market_day", "ingest_nsei_data", "validate_raw_data", "spark_transform",
         "load_to_duckdb", "dbt_seed", "dbt_run", "dbt_test", "send_pipeline_summary"]
out = {"generated_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
       "python": platform.python_version(), "cpu_count_vm": os.cpu_count()}

def section(name):
    def deco(fn):
        try: out[name] = fn()
        except Exception as exc: out[name] = {"error": "%s: %s" % (type(exc).__name__, exc)}
        return fn
    return deco

@section("versions")
def _():
    names = ["apache-airflow", "pyspark", "duckdb", "dbt-core", "dbt-duckdb", "pyarrow",
             "boto3", "yfinance", "pandas", "s3fs"]
    v = {}
    for n in names:
        try: v[n] = metadata.version(n)
        except Exception: v[n] = None
    return v

@section("vm_mem_total_gb")
def _():
    for line in open("/proc/meminfo"):
        if line.startswith("MemTotal"): return round(int(line.split()[1]) / 1048576, 2)

@section("duckdb")
def _():
    import duckdb
    con = duckdb.connect(DB, read_only=True)
    tabs = con.execute("select table_schema, table_name, table_type from information_schema.tables "
                       "where table_schema not in ('information_schema','pg_catalog') order by 1,2").fetchall()
    res = {"tables": {}}
    for sch, name, typ in tabs:
        cols = con.execute("select count(*) from information_schema.columns where table_schema=? and table_name=?",
                           [sch, name]).fetchone()[0]
        rows = con.execute('select count(*) from "%s"."%s"' % (sch, name)).fetchone()[0]
        res["tables"]["%s.%s" % (sch, name)] = {"type": typ, "columns": cols, "rows": rows}
    r = con.execute("select count(distinct symbol), min(trade_date), max(trade_date), count(distinct trade_date) "
                    "from raw.nsei_daily").fetchone()
    res["raw_nsei_daily"] = {"symbols": r[0], "first_date": str(r[1]), "last_date": str(r[2]), "dates": r[3]}
    res["raw_rows_per_date"] = {str(d): [n, p] for d, n, p in con.execute(
        "select trade_date, count(*), count(prev_close) from raw.nsei_daily group by 1 order by 1").fetchall()}
    try:
        m = con.execute(
            "select count(*), count(vol_10d), count(vol_20d), count(roc_5d), count(roc_20d), count(sharpe_20d) "
            "from main_marts.mart_nsei_rolling_metrics"
        ).fetchone()
        res["mart_rolling_completeness"] = {
            "total_rows": m[0],
            "vol_10d_non_null": m[1],
            "vol_20d_non_null": m[2],
            "roc_5d_non_null": m[3],
            "roc_20d_non_null": m[4],
            "sharpe_20d_non_null": m[5],
        }
    except Exception:
        pass
    return res

@section("dbt_last_invocation")
def _():
    rr = json.load(open(RR))
    st = collections.Counter(r["status"] for r in rr["results"])
    return {"dbt_version": rr["metadata"]["dbt_version"], "generated_at": rr["metadata"]["generated_at"],
            "command": rr.get("args", {}).get("which"), "n_results": len(rr["results"]), "status_counts": dict(st),
            "unique_ids": sorted(r["unique_id"] for r in rr["results"])}

@section("task_timing_seconds")
def _():
    from airflow import settings
    from sqlalchemy import text
    q = text("select dr.execution_date, ti.task_id, ti.end_date from task_instance ti "
             "join dag_run dr on ti.dag_id = dr.dag_id and ti.run_id = dr.run_id "
             "where ti.dag_id = 'nsei_daily_pipeline' and ti.state = 'success' "
             "order by dr.execution_date, ti.end_date")
    with settings.engine.connect() as c: rows = c.execute(q).fetchall()
    runs = collections.defaultdict(dict)
    for ex, task, end in rows: runs[str(ex)[:10]][task] = end
    res = {}
    for d, ends in runs.items():
        prev = None; t = {}
        for task in ORDER:
            if task in ends and prev is not None: t[task] = round((ends[task] - prev).total_seconds(), 1)
            if task in ends: prev = ends[task]
        if "check_market_day" in ends and "send_pipeline_summary" in ends:
            t["total"] = round((ends["send_pipeline_summary"] - ends["check_market_day"]).total_seconds(), 1)
        res[d] = t
    res["_method"] = "difference of consecutive task end_date values (tasks run sequentially)"
    return res

print(json.dumps(out, indent=2, sort_keys=True))
