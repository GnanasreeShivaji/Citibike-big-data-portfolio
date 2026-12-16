"""Automated data-quality & pipeline reconciliation test suite (pytest)."""

from __future__ import annotations

import duckdb
import pytest

from src.config import (
    BRONZE_TRIPS_PARQUET,
    BRONZE_WEATHER_PARQUET,
    DATA_PROFILE_MD,
    DATA_QUALITY_REPORT_MD,
    DQ_SUMMARY_PARQUET,
    GOLD_CSV_DIR,
    GOLD_MARTS_DIR,
    GOLD_SCHEMA_MD,
    GOLD_STAR_DIR,
    MAX_DURATION_SEC,
    MIN_DURATION_SEC,
    NYC_LAT_MAX,
    NYC_LAT_MIN,
    NYC_LNG_MAX,
    NYC_LNG_MIN,
    QUARANTINE_TRIPS_PARQUET,
    SILVER_TRIPS_DIR,
    SILVER_WEATHER_PARQUET,
)


@pytest.fixture(scope="module")
def con() -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect()
    yield conn
    conn.close()


# ---------------------------------------------------------------------------
# 1. Bronze Layer Checks
# ---------------------------------------------------------------------------

def test_bronze_files_and_counts(con: duckdb.DuckDBPyConnection) -> None:
    assert BRONZE_TRIPS_PARQUET.exists()
    assert BRONZE_WEATHER_PARQUET.exists()
    assert DATA_PROFILE_MD.exists()

    trips_n = con.execute(f"SELECT COUNT(*) FROM read_parquet('{BRONZE_TRIPS_PARQUET.as_posix()}')").fetchone()[0]
    weather_n = con.execute(f"SELECT COUNT(*) FROM read_parquet('{BRONZE_WEATHER_PARQUET.as_posix()}')").fetchone()[0]
    assert trips_n == 1_000_000
    assert weather_n == 365


def test_bronze_audit_columns_present(con: duckdb.DuckDBPyConnection) -> None:
    cols = {
        r[0]
        for r in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{BRONZE_TRIPS_PARQUET.as_posix()}')"
        ).fetchall()
    }
    assert {"_bronze_row_id", "_ingested_at", "_source_file"}.issubset(cols)


# ---------------------------------------------------------------------------
# 2. Silver & Quarantine Reconciliation Checks
# ---------------------------------------------------------------------------

def test_exact_row_conservation(con: duckdb.DuckDBPyConnection) -> None:
    bronze_n = con.execute(f"SELECT COUNT(*) FROM read_parquet('{BRONZE_TRIPS_PARQUET.as_posix()}')").fetchone()[0]
    silver_n = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{SILVER_TRIPS_DIR.as_posix()}/**/*.parquet', hive_partitioning=true)"
    ).fetchone()[0]
    quarantine_n = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{QUARANTINE_TRIPS_PARQUET.as_posix()}')"
    ).fetchone()[0]

    assert silver_n > 0
    assert quarantine_n > 0
    assert bronze_n == silver_n + quarantine_n


def test_silver_trips_quality_invariants(con: duckdb.DuckDBPyConnection) -> None:
    glob = f"{SILVER_TRIPS_DIR.as_posix()}/**/*.parquet"
    row = con.execute(
        f"""
        SELECT
            COUNT(*) AS total,
            COUNT(DISTINCT ride_id) AS unique_rides,
            MIN(duration_sec) AS min_dur,
            MAX(duration_sec) AS max_dur,
            SUM(CASE WHEN start_station_id IS NULL OR end_station_id IS NULL THEN 1 ELSE 0 END) AS null_stations,
            SUM(CASE WHEN start_lat < {NYC_LAT_MIN} OR start_lat > {NYC_LAT_MAX}
                      OR start_lng < {NYC_LNG_MIN} OR start_lng > {NYC_LNG_MAX}
                      OR end_lat < {NYC_LAT_MIN} OR end_lat > {NYC_LAT_MAX}
                      OR end_lng < {NYC_LNG_MIN} OR end_lng > {NYC_LNG_MAX} THEN 1 ELSE 0 END) AS bad_coords,
            SUM(CASE WHEN REGEXP_MATCHES(start_station_id, '^[0-9]+\\.[0-9]$')
                      OR REGEXP_MATCHES(end_station_id, '^[0-9]+\\.[0-9]$') THEN 1 ELSE 0 END) AS truncated_station_ids,
            COUNT(DISTINCT year_month) AS partitions
        FROM read_parquet('{glob}', hive_partitioning=true)
        """
    ).fetchone()

    total, unique_rides, min_dur, max_dur, null_stations, bad_coords, truncated_ids, partitions = row
    assert total == unique_rides, "Duplicate ride_id found in Silver"
    assert min_dur >= MIN_DURATION_SEC
    assert max_dur <= MAX_DURATION_SEC
    assert null_stations == 0
    assert bad_coords == 0
    assert truncated_ids == 0, "Float-truncated single-decimal station IDs remain in Silver"
    assert partitions == 12


def test_quarantine_every_row_has_reason(con: duckdb.DuckDBPyConnection) -> None:
    assert DQ_SUMMARY_PARQUET.exists()
    assert DATA_QUALITY_REPORT_MD.exists()
    untagged = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{QUARANTINE_TRIPS_PARQUET.as_posix()}') WHERE LEN(failed_rules) = 0"
    ).fetchone()[0]
    assert untagged == 0


def test_silver_weather_completeness_and_seasonality(con: duckdb.DuckDBPyConnection) -> None:
    row = con.execute(
        f"""
        SELECT
            COUNT(*) AS days,
            COUNT(DISTINCT weather_date) AS unique_days,
            SUM(CASE WHEN tmin_f > tavg_f OR tavg_f > tmax_f THEN 1 ELSE 0 END) AS bad_order,
            AVG(CASE WHEN MONTH(weather_date) = 1 THEN tavg_f END) AS jan_avg,
            AVG(CASE WHEN MONTH(weather_date) = 7 THEN tavg_f END) AS jul_avg,
            SUM(CASE WHEN precipitation_in IS NULL OR new_snow_in IS NULL THEN 1 ELSE 0 END) AS null_precip
        FROM read_parquet('{SILVER_WEATHER_PARQUET.as_posix()}')
        """
    ).fetchone()

    days, unique_days, bad_order, jan_avg, jul_avg, null_precip = row
    assert days == 365
    assert unique_days == 365
    assert bad_order == 0
    assert null_precip == 0
    assert jul_avg > jan_avg + 20, "DD/MM/YY seasonal sanity check failed (July should be much warmer than January)"


# ---------------------------------------------------------------------------
# 3. Gold Star Schema & BI Mart Checks
# ---------------------------------------------------------------------------

def test_gold_star_schema_referential_integrity(con: duckdb.DuckDBPyConnection) -> None:
    assert GOLD_SCHEMA_MD.exists()
    silver_n = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{SILVER_TRIPS_DIR.as_posix()}/**/*.parquet', hive_partitioning=true)"
    ).fetchone()[0]
    fact_n = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{(GOLD_STAR_DIR / 'fact_trips').as_posix()}/**/*.parquet', hive_partitioning=true)"
    ).fetchone()[0]
    dim_date_n = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{(GOLD_STAR_DIR / 'dim_date.parquet').as_posix()}')"
    ).fetchone()[0]
    dim_weather_n = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{(GOLD_STAR_DIR / 'dim_weather.parquet').as_posix()}')"
    ).fetchone()[0]

    assert fact_n == silver_n
    assert dim_date_n == 365
    assert dim_weather_n == 365


def test_gold_marts_conservation_and_csv_parity(con: duckdb.DuckDBPyConnection) -> None:
    fact_trips, fact_ebike, fact_dur = con.execute(
        f"""
        SELECT SUM(trip_count), SUM(is_ebike_int), SUM(duration_sec)
        FROM read_parquet('{(GOLD_STAR_DIR / 'fact_trips').as_posix()}/**/*.parquet', hive_partitioning=true)
        """
    ).fetchone()

    # Daily mart exact additive agreement
    daily_rows, daily_trips, daily_ebike, daily_dur = con.execute(
        f"""
        SELECT COUNT(*), SUM(trip_count), SUM(ebike_trips), SUM(total_duration_sec)
        FROM read_parquet('{(GOLD_MARTS_DIR / 'gold_daily_kpis.parquet').as_posix()}')
        """
    ).fetchone()
    assert daily_rows == 365
    assert daily_trips == fact_trips
    assert daily_ebike == fact_ebike
    assert daily_dur == fact_dur

    # Station rebalancing global flow conservation
    dep, arr, net = con.execute(
        f"""
        SELECT SUM(departures), SUM(arrivals), SUM(net_flow)
        FROM read_parquet('{(GOLD_MARTS_DIR / 'gold_station_rebalancing_annual.parquet').as_posix()}')
        """
    ).fetchone()
    assert dep == fact_trips
    assert arr == fact_trips
    assert net == 0

    # Parquet vs CSV export parity for every BI mart
    for mart in (
        "gold_daily_kpis",
        "gold_station_rebalancing_annual",
        "gold_station_rebalancing_monthly",
        "gold_hourly_weather_patterns",
    ):
        pq_n = con.execute(f"SELECT COUNT(*) FROM read_parquet('{(GOLD_MARTS_DIR / f'{mart}.parquet').as_posix()}')").fetchone()[0]
        csv_n = con.execute(f"SELECT COUNT(*) FROM read_csv_auto('{(GOLD_CSV_DIR / f'{mart}.csv').as_posix()}')").fetchone()[0]
        assert pq_n == csv_n and pq_n > 0
