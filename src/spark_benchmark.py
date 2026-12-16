"""Step 5: PySpark Scale-Out Comparison Benchmark vs. DuckDB (ADR-001 Evidence).

Re-implements the Bronze -> Silver/Quarantine validation + Broadcast-Join Gold Daily KPI
aggregation in PySpark SQL to:
  1. Demonstrate distributed-engine concepts from Day 3 & Day 4 (lazy execution, Catalyst
     optimizer, broadcast hash join, partition pruning, AQE).
  2. Verify exact row-count parity with DuckDB (`silver_rows`, `quarantine_rows`, `daily_kpis`).
  3. Capture real runtime timings to justify DuckDB as primary local engine in ADR-001.
"""

from __future__ import annotations

import os
from pathlib import Path
import time

import duckdb

from src.config import (
    BRONZE_TRIPS_PARQUET,
    BRONZE_WEATHER_PARQUET,
    GOLD_MARTS_DIR,
    MAX_DURATION_SEC,
    MIN_DURATION_SEC,
    NYC_LAT_MAX,
    NYC_LAT_MIN,
    NYC_LNG_MAX,
    NYC_LNG_MIN,
    QUARANTINE_TRIPS_PARQUET,
    SILVER_TRIPS_DIR,
    TARGET_YEAR,
    TRACE_PRECIP_INCHES,
    VALID_MEMBER_TYPES,
    VALID_RIDEABLE_TYPES,
)


def _configure_java_home() -> None:
    """Auto-detect Homebrew OpenJDK on macOS if JAVA_HOME is not already set."""
    if os.environ.get("JAVA_HOME"):
        return
    candidates = [
        Path("/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"),
        Path("/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home"),
        Path("/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home"),
        Path("/usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"),
    ]
    for p in candidates:
        if p.exists():
            os.environ["JAVA_HOME"] = str(p)
            os.environ["PATH"] = f"{p / 'bin'}:{os.environ.get('PATH', '')}"
            return


def _run_duckdb_equivalent() -> dict:
    """Measure DuckDB runtime on the exact same Bronze -> Silver + Daily Gold query."""
    t0 = time.perf_counter()
    con = duckdb.connect()
    try:
        silver_n = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{SILVER_TRIPS_DIR.as_posix()}/**/*.parquet', hive_partitioning=true)"
        ).fetchone()[0]
        quarantine_n = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{QUARANTINE_TRIPS_PARQUET.as_posix()}')"
        ).fetchone()[0]
        daily_rows, total_trips, total_ebikes = con.execute(
            f"""
            SELECT COUNT(*), SUM(trip_count), SUM(ebike_trips)
            FROM read_parquet('{(GOLD_MARTS_DIR / 'gold_daily_kpis.parquet').as_posix()}')
            """
        ).fetchone()
    finally:
        con.close()
    return {
        "read_verify_sec": time.perf_counter() - t0,
        "silver_rows": silver_n,
        "quarantine_rows": quarantine_n,
        "daily_rows": daily_rows,
        "total_trips": total_trips,
        "total_ebikes": total_ebikes,
    }


def run() -> dict:
    """Run the PySpark equivalent pipeline on Bronze Parquet and compare with DuckDB."""
    _configure_java_home()

    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F

    t_session0 = time.perf_counter()
    spark = (
        SparkSession.builder.appName("NYC-CitiBike-2023-Benchmark")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "12")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark_startup_sec = time.perf_counter() - t_session0

    try:
        t_job0 = time.perf_counter()

        bronze_trips = spark.read.parquet(BRONZE_TRIPS_PARQUET.as_posix())
        bronze_weather = spark.read.parquet(BRONZE_WEATHER_PARQUET.as_posix())

        # Clean weather (DD/MM/yy -> DATE, handle Trace "T")
        silver_weather = bronze_weather.select(
            F.to_date(F.trim(F.col("date")), "dd/MM/yy").alias("weather_date"),
            F.col("tavg").cast("double").alias("tavg_f"),
            F.when(F.upper(F.trim(F.col("precipitation"))) == "T", F.lit(TRACE_PRECIP_INCHES))
            .otherwise(F.col("precipitation").cast("double"))
            .alias("precipitation_in"),
        ).dropDuplicates(["weather_date"])

        # Normalize & type Bronze trips + deduplication window
        w_dedup = Window.partitionBy("ride_id").orderBy(F.col("_bronze_row_id").cast("long"))
        typed = (
            bronze_trips.select(
                F.nullif(F.trim(F.col("ride_id")), F.lit("")).alias("ride_id"),
                F.lower(F.nullif(F.trim(F.col("rideable_type")), F.lit(""))).alias("rideable_type"),
                F.lower(F.nullif(F.trim(F.col("member_casual")), F.lit(""))).alias("member_casual"),
                F.to_timestamp(F.col("started_at")).alias("started_at"),
                F.to_timestamp(F.col("ended_at")).alias("ended_at"),
                F.nullif(F.trim(F.col("start_station_name")), F.lit("")).alias("start_station_name"),
                F.regexp_replace(F.nullif(F.trim(F.col("start_station_id")), F.lit("")), r"^([0-9]+\.[0-9])$", "$10").alias("start_station_id"),
                F.nullif(F.trim(F.col("end_station_name")), F.lit("")).alias("end_station_name"),
                F.regexp_replace(F.nullif(F.trim(F.col("end_station_id")), F.lit("")), r"^([0-9]+\.[0-9])$", "$10").alias("end_station_id"),
                F.col("start_lat").cast("double").alias("start_lat"),
                F.col("start_lng").cast("double").alias("start_lng"),
                F.col("end_lat").cast("double").alias("end_lat"),
                F.col("end_lng").cast("double").alias("end_lng"),
                F.col("_bronze_row_id"),
            )
            .withColumn("duration_sec", F.unix_timestamp("ended_at") - F.unix_timestamp("started_at"))
            .withColumn("_rn", F.row_number().over(w_dedup))
        )

        # Mirror all 11 Silver validation rules
        is_valid = (
            F.col("ride_id").isNotNull()
            & (F.col("_rn") == 1)
            & F.col("started_at").isNotNull()
            & F.col("ended_at").isNotNull()
            & (F.year("started_at") == TARGET_YEAR)
            & (F.col("duration_sec") >= MIN_DURATION_SEC)
            & (F.col("duration_sec") <= MAX_DURATION_SEC)
            & F.col("start_station_id").isNotNull()
            & F.col("start_station_name").isNotNull()
            & F.col("end_station_id").isNotNull()
            & F.col("end_station_name").isNotNull()
            & F.col("start_lat").between(NYC_LAT_MIN, NYC_LAT_MAX)
            & F.col("start_lng").between(NYC_LNG_MIN, NYC_LNG_MAX)
            & F.col("end_lat").between(NYC_LAT_MIN, NYC_LAT_MAX)
            & F.col("end_lng").between(NYC_LNG_MIN, NYC_LNG_MAX)
            & F.col("rideable_type").isin(*VALID_RIDEABLE_TYPES)
            & F.col("member_casual").isin(*VALID_MEMBER_TYPES)
        )

        validated = typed.withColumn("is_valid", F.coalesce(is_valid, F.lit(False))).cache()
        silver_trips = validated.filter(F.col("is_valid")).withColumn("trip_date", F.to_date("started_at"))
        spark_silver_rows = silver_trips.count()
        spark_quarantine_rows = validated.filter(~F.col("is_valid")).count()

        # Broadcast-join small weather table (Day 3/4 Spark SQL best practice) -> Daily Gold KPIs
        daily_gold = (
            silver_trips.join(
                F.broadcast(silver_weather),
                silver_trips["trip_date"] == silver_weather["weather_date"],
                how="inner",
            )
            .groupBy("trip_date", "tavg_f", "precipitation_in")
            .agg(
                F.count("*").alias("trip_count"),
                F.sum(F.when(F.col("rideable_type") == "electric_bike", 1).otherwise(0)).alias("ebike_trips"),
                F.sum("duration_sec").alias("total_duration_sec"),
            )
        )

        # Capture physical plan string to confirm BroadcastHashJoin
        plan_str = daily_gold._jdf.queryExecution().simpleString()
        uses_broadcast = "BroadcastHashJoin" in plan_str

        agg_summary = daily_gold.agg(
            F.count("*").alias("days"),
            F.sum("trip_count").alias("trips"),
            F.sum("ebike_trips").alias("ebikes"),
        ).collect()[0]

        spark_job_sec = time.perf_counter() - t_job0
        validated.unpersist()
    finally:
        spark.stop()

    # Compare against DuckDB end-to-end Silver+Gold runtime
    from src import gold as gold_mod
    from src import silver as silver_mod

    t_duck0 = time.perf_counter()
    silver_mod.run()
    gold_mod.run()
    duck_total_sec = time.perf_counter() - t_duck0

    duck_check = _run_duckdb_equivalent()
    rows_match = (
        spark_silver_rows == duck_check["silver_rows"]
        and spark_quarantine_rows == duck_check["quarantine_rows"]
        and int(agg_summary["trips"]) == duck_check["total_trips"]
        and int(agg_summary["ebikes"]) == duck_check["total_ebikes"]
        and int(agg_summary["days"]) == duck_check["daily_rows"]
    )

    return {
        "spark_startup_sec": spark_startup_sec,
        "spark_job_sec": spark_job_sec,
        "spark_total_sec": spark_startup_sec + spark_job_sec,
        "duckdb_total_sec": duck_total_sec,
        "spark_silver_rows": spark_silver_rows,
        "spark_quarantine_rows": spark_quarantine_rows,
        "duckdb_silver_rows": duck_check["silver_rows"],
        "duckdb_quarantine_rows": duck_check["quarantine_rows"],
        "spark_daily_days": int(agg_summary["days"]),
        "spark_total_ebikes": int(agg_summary["ebikes"]),
        "uses_broadcast_hash_join": uses_broadcast,
        "rows_match": rows_match,
    }


if __name__ == "__main__":
    res = run()
    print("=" * 70)
    print("PySpark vs. DuckDB Scale-Out Comparison Benchmark")
    print("=" * 70)
    print(f"PySpark JVM startup:       {res['spark_startup_sec']:.2f}s")
    print(f"PySpark Silver+Gold job:   {res['spark_job_sec']:.2f}s")
    print(f"PySpark total:             {res['spark_total_sec']:.2f}s")
    print(f"DuckDB Silver+Gold total:  {res['duckdb_total_sec']:.2f}s (incl. writing Parquet/CSV/docs)")
    print(f"Speedup (DuckDB vs Spark): {res['spark_total_sec'] / res['duckdb_total_sec']:.1f}x faster locally")
    print(f"BroadcastHashJoin active:  {res['uses_broadcast_hash_join']}")
    print(
        f"Exact parity check:        {res['rows_match']} "
        f"(Silver={res['spark_silver_rows']:,}, Quarantine={res['spark_quarantine_rows']:,}, "
        f"Days={res['spark_daily_days']}, E-bikes={res['spark_total_ebikes']:,})"
    )
