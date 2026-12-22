"""
PySpark Transform: NSEI Raw → Processed
Reads raw Parquet from S3 (run date + up to 7 prior days for LAG),
engineers features, writes processed Parquet back to S3.

Features:
  prev_close          LAG(close, 1) - last available close in the 7 prior calendar days
  daily_return        (close - prev_close) / prev_close
  typical_price       (high + low + close) / 3
  dollar_volume       close * volume
  intraday_range_pct  (high - low) / open * 100
  gap_pct             (open - prev_close) / prev_close * 100
  is_green            close >= open

Run:
    spark-submit transform_nsei.py \
        --date  2025-04-24 \
        --input  s3a://nsei-datalake/raw/nsei/daily \
        --output s3a://nsei-datalake/processed/nsei/daily
"""

import argparse
import logging
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, BooleanType

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def get_spark(s3_endpoint: str = "http://localstack:4566") -> SparkSession:
    """Create and return a SparkSession configured for S3A access."""
    access_key = os.environ.get("AWS_ACCESS_KEY_ID", "test")
    secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "test")
    return (
        SparkSession.builder
        .appName("nsei_daily_transform")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def _lookback_dates(execution_date: str, days: int = 7) -> list:
    """Return execution_date plus up to `days` prior calendar dates, oldest first."""
    # Weekends/holidays have no partition, so LAG needs more than 1 day back.
    anchor_date = datetime.strptime(execution_date, "%Y-%m-%d")
    return [(anchor_date - timedelta(days=i)).strftime("%Y-%m-%d") for i in range(days, -1, -1)]


def transform(spark: SparkSession, input_path: str, output_path: str, run_date: str) -> int:
    """Read raw Parquet lookback partitions, quarantine bad rows, engineer features, and write processed output."""
    lookback = _lookback_dates(run_date)

    # -- Read run_date + up to 7 prior calendar days so LAG spans weekends/holidays --
    frames = []
    for partition_date in lookback:
        partition_path = f"{input_path}/date={partition_date}"
        try:
            frames.append(
                spark.read.parquet(partition_path)
                     .withColumn("_partition_date", F.lit(partition_date))
            )
        except Exception as exc:
            if "PATH_NOT_FOUND" not in str(exc) and "Path does not exist" not in str(exc):
                raise
            logger.warning("No partition found at %s — skipping", partition_path)

    if not frames:
        raise RuntimeError(f"No input data found for any of {lookback}")

    from functools import reduce
    from pyspark.sql import DataFrame
    raw_df = reduce(DataFrame.union, frames)

    # ── Normalise column names ────────────────────────────────────────────────
    raw_df = raw_df.toDF(*[col.lower().replace(" ", "_") for col in raw_df.columns])

    # Rename 'date' → 'trade_date' if present (yfinance output)
    if "date" in raw_df.columns:
        raw_df = raw_df.withColumnRenamed("date", "trade_date")

    # ── Cast & persist to avoid re-scanning S3 across quarantine + transform ──
    raw_df = (
        raw_df
        .withColumn("trade_date", F.to_date("trade_date"))
        .withColumn("open",       F.col("open").cast(DoubleType()))
        .withColumn("high",       F.col("high").cast(DoubleType()))
        .withColumn("low",        F.col("low").cast(DoubleType()))
        .withColumn("close",      F.col("close").cast(DoubleType()))
        .withColumn("volume",     F.col("volume").cast(LongType()))
        .persist()
    )

    # ── Quarantine bad rows ───────────────────────────────────────────────────
    bad_filter = (
        F.col("close").isNull() |
        F.col("volume").isNull() |
        (F.col("high") < F.col("low")) |
        (F.col("close") <= 0)
    )
    bad_rows_df = raw_df.filter(bad_filter)
    bad_count = bad_rows_df.count()
    if bad_count > 0:
        logger.warning("Quarantining %d bad rows", bad_count)
        (
            bad_rows_df.filter(F.col("trade_date") == F.lit(run_date))
               .write.mode("overwrite")
               .parquet(f"{output_path}/_quarantine/date={run_date}")
        )

    clean_df = raw_df.filter(~bad_filter)

    # ── Window for LAG ────────────────────────────────────────────────────────
    symbol_window = Window.partitionBy("symbol").orderBy("trade_date")

    # ── Feature engineering ───────────────────────────────────────────────────
    enriched_df = (
        clean_df
        .withColumn("prev_close",
            F.lag("close", 1).over(symbol_window))
        .withColumn("daily_return",
            F.when(
                F.col("prev_close").isNotNull() & (F.col("prev_close") != 0),
                (F.col("close") - F.col("prev_close")) / F.col("prev_close")
            ).otherwise(F.lit(None).cast(DoubleType())))
        .withColumn("typical_price",
            (F.col("high") + F.col("low") + F.col("close")) / F.lit(3.0))
        .withColumn("dollar_volume",
            F.col("close") * F.col("volume").cast(DoubleType()))
        .withColumn("intraday_range_pct",
            F.when(F.col("open") != 0,
                (F.col("high") - F.col("low")) / F.col("open") * F.lit(100.0)
            ).otherwise(F.lit(None).cast(DoubleType())))
        .withColumn("gap_pct",
            F.when(
                F.col("prev_close").isNotNull() & (F.col("prev_close") != 0),
                (F.col("open") - F.col("prev_close")) / F.col("prev_close") * F.lit(100.0)
            ).otherwise(F.lit(None).cast(DoubleType())))
        .withColumn("is_green",
            (F.col("close") >= F.col("open")).cast(BooleanType()))
        .withColumn("processed_at", F.current_timestamp())
    )

    # ── Filter to target date only ────────────────────────────────────────────
    output_df = enriched_df.filter(F.col("trade_date") == F.lit(run_date))

    output_df = output_df.select(
        "symbol",
        "trade_date",
        "open", "high", "low", "close",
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
    ).persist()

    try:
        (
            output_df
            .repartition("symbol")
            .write
            .partitionBy("symbol")
            .mode("overwrite")
            .parquet(f"{output_path}/date={run_date}")
        )
        row_count = output_df.count()
    finally:
        output_df.unpersist()
        raw_df.unpersist()

    logger.info("Wrote %d rows → %s/date=%s", row_count, output_path, run_date)
    return row_count


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date",     required=True, help="YYYY-MM-DD")
    parser.add_argument("--input",    required=True, help="S3 raw base path")
    parser.add_argument("--output",   required=True, help="S3 processed base path")
    parser.add_argument("--s3-endpoint", default="http://localstack:4566")
    args = parser.parse_args()

    spark = get_spark(s3_endpoint=args.s3_endpoint)
    try:
        row_count = transform(spark, args.input, args.output, args.date)
        if row_count == 0:
            raise SystemExit(1)
    finally:
        spark.stop()