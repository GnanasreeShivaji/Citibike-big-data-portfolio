"""Step 2: Bronze Layer Ingestion & Automated Data Profiling.

Ingests raw CSV sources into immutable Bronze Parquet files (all_varchar=true so
no raw values are silently cast or lost) with ingestion audit metadata, then
profiles both Bronze tables and writes docs/data_profile.md.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import time

import duckdb

from src.config import (
    BRONZE_DIR,
    BRONZE_TRIPS_PARQUET,
    BRONZE_WEATHER_PARQUET,
    DATA_PROFILE_MD,
    DOCS_DIR,
    NYC_LAT_MAX,
    NYC_LAT_MIN,
    NYC_LNG_MAX,
    NYC_LNG_MIN,
    RAW_TRIPS_CSV,
    RAW_WEATHER_CSV,
)


def _mb(path: Path) -> float:
    return path.stat().st_size / (1024 * 1024)


def ingest_bronze(con: duckdb.DuckDBPyConnection) -> dict:
    """Ingest raw CSVs into immutable Bronze Parquet files."""
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    t0 = time.perf_counter()

    # 1. Citi Bike trips — keep all columns raw VARCHAR; name the blank index col raw_row_index
    trips_sql = f"""
    COPY (
        SELECT
            column00 AS raw_row_index,
            ride_id,
            rideable_type,
            started_at,
            ended_at,
            start_station_name,
            start_station_id,
            end_station_name,
            end_station_id,
            start_lat,
            start_lng,
            end_lat,
            end_lng,
            member_casual,
            ROW_NUMBER() OVER () AS _bronze_row_id,
            '{ingested_at}' AS _ingested_at,
            '{RAW_TRIPS_CSV.name}' AS _source_file
        FROM read_csv(
            '{RAW_TRIPS_CSV.as_posix()}',
            header = true,
            all_varchar = true,
            nullstr = ''
        )
    ) TO '{BRONZE_TRIPS_PARQUET.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """
    con.execute(trips_sql)

    # 2. NYC Daily Weather — raw VARCHAR, explicitly name columns to strip UTF-8 BOM cleanly
    weather_sql = f"""
    COPY (
        SELECT
            date,
            tmax,
            tmin,
            tavg,
            departure,
            HDD,
            CDD,
            precipitation,
            new_snow,
            snow_depth,
            ROW_NUMBER() OVER () AS _bronze_row_id,
            '{ingested_at}' AS _ingested_at,
            '{RAW_WEATHER_CSV.name}' AS _source_file
        FROM read_csv(
            '{RAW_WEATHER_CSV.as_posix()}',
            header = true,
            all_varchar = true,
            nullstr = '',
            names = [
                'date', 'tmax', 'tmin', 'tavg', 'departure',
                'HDD', 'CDD', 'precipitation', 'new_snow', 'snow_depth'
            ]
        )
    ) TO '{BRONZE_WEATHER_PARQUET.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);
    """
    con.execute(weather_sql)

    elapsed = time.perf_counter() - t0
    trips_rows = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{BRONZE_TRIPS_PARQUET.as_posix()}')"
    ).fetchone()[0]
    weather_rows = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{BRONZE_WEATHER_PARQUET.as_posix()}')"
    ).fetchone()[0]

    return {
        "ingested_at": ingested_at,
        "elapsed_sec": elapsed,
        "trips_rows": trips_rows,
        "weather_rows": weather_rows,
        "trips_csv_mb": _mb(RAW_TRIPS_CSV),
        "trips_parquet_mb": _mb(BRONZE_TRIPS_PARQUET),
        "weather_csv_kb": RAW_WEATHER_CSV.stat().st_size / 1024,
        "weather_parquet_kb": BRONZE_WEATHER_PARQUET.stat().st_size / 1024,
    }


def _profile_nulls(con: duckdb.DuckDBPyConnection, parquet_path: Path, exclude_meta: bool = True) -> list[tuple]:
    cols = [
        r[0]
        for r in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{parquet_path.as_posix()}')"
        ).fetchall()
    ]
    if exclude_meta:
        cols = [c for c in cols if not c.startswith("_")]

    total = con.execute(f"SELECT COUNT(*) FROM read_parquet('{parquet_path.as_posix()}')").fetchone()[0]
    results = []
    for col in cols:
        null_cnt, distinct_cnt = con.execute(
            f"""
            SELECT
                COUNT(*) - COUNT("{col}") AS nulls,
                COUNT(DISTINCT "{col}") AS n_distinct
            FROM read_parquet('{parquet_path.as_posix()}')
            """
        ).fetchone()
        results.append((col, null_cnt, 100.0 * null_cnt / total if total else 0.0, distinct_cnt))
    return results


def generate_data_profile(con: duckdb.DuckDBPyConnection, meta: dict) -> Path:
    """Profile both Bronze tables and write docs/data_profile.md."""
    DOCS_DIR.mkdir(parents=True, exist_ok=True)
    tp = BRONZE_TRIPS_PARQUET.as_posix()
    wp = BRONZE_WEATHER_PARQUET.as_posix()

    trips_nulls = _profile_nulls(con, BRONZE_TRIPS_PARQUET)
    weather_nulls = _profile_nulls(con, BRONZE_WEATHER_PARQUET)

    # Categorical distributions
    rideable_dist = con.execute(
        f"SELECT rideable_type, COUNT(*) AS cnt FROM read_parquet('{tp}') GROUP BY 1 ORDER BY 2 DESC"
    ).fetchall()
    member_dist = con.execute(
        f"SELECT member_casual, COUNT(*) AS cnt FROM read_parquet('{tp}') GROUP BY 1 ORDER BY 2 DESC"
    ).fetchall()
    monthly_dist = con.execute(
        f"SELECT SUBSTR(started_at, 1, 7) AS ym, COUNT(*) AS cnt FROM read_parquet('{tp}') GROUP BY 1 ORDER BY 1"
    ).fetchall()

    # Trip anomalies
    anomalies = con.execute(
        f"""
        WITH parsed AS (
            SELECT
                ride_id,
                TRY_CAST(started_at AS TIMESTAMP) AS s_ts,
                TRY_CAST(ended_at AS TIMESTAMP) AS e_ts,
                TRY_CAST(start_lat AS DOUBLE) AS slat,
                TRY_CAST(start_lng AS DOUBLE) AS slng,
                TRY_CAST(end_lat AS DOUBLE) AS elat,
                TRY_CAST(end_lng AS DOUBLE) AS elng,
                start_station_id,
                end_station_id
            FROM read_parquet('{tp}')
        ),
        calc AS (
            SELECT *, DATE_DIFF('second', s_ts, e_ts) AS dur_sec
            FROM parsed
        )
        SELECT
            COUNT(*) AS total_rows,
            COUNT(*) - COUNT(DISTINCT ride_id) AS duplicate_ride_ids,
            SUM(CASE WHEN s_ts IS NULL OR e_ts IS NULL THEN 1 ELSE 0 END) AS bad_timestamps,
            SUM(CASE WHEN dur_sec < 0 THEN 1 ELSE 0 END) AS negative_duration,
            SUM(CASE WHEN dur_sec = 0 THEN 1 ELSE 0 END) AS zero_duration,
            SUM(CASE WHEN dur_sec > 0 AND dur_sec < 60 THEN 1 ELSE 0 END) AS short_lt_60s,
            SUM(CASE WHEN dur_sec > 21600 THEN 1 ELSE 0 END) AS long_gt_6h,
            SUM(CASE WHEN dur_sec > 86400 THEN 1 ELSE 0 END) AS extreme_gt_24h,
            SUM(CASE WHEN start_station_id IS NULL THEN 1 ELSE 0 END) AS null_start_station,
            SUM(CASE WHEN end_station_id IS NULL THEN 1 ELSE 0 END) AS null_end_station,
            SUM(CASE WHEN elat IS NULL OR elng IS NULL THEN 1 ELSE 0 END) AS null_end_coords,
            SUM(CASE WHEN slat IS NOT NULL AND (slat < {NYC_LAT_MIN} OR slat > {NYC_LAT_MAX} OR slng < {NYC_LNG_MIN} OR slng > {NYC_LNG_MAX}) THEN 1 ELSE 0 END) AS start_oob,
            SUM(CASE WHEN elat IS NOT NULL AND (elat < {NYC_LAT_MIN} OR elat > {NYC_LAT_MAX} OR elng < {NYC_LNG_MIN} OR elng > {NYC_LNG_MAX}) THEN 1 ELSE 0 END) AS end_oob,
            MIN(s_ts) AS min_start,
            MAX(s_ts) AS max_start,
            MIN(dur_sec) AS min_dur_sec,
            PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY dur_sec) AS median_dur_sec,
            MAX(dur_sec) AS max_dur_sec
        FROM calc
        """
    ).fetchone()

    # Weather anomalies & ranges
    weather_stats = con.execute(
        f"""
        WITH w AS (
            SELECT
                STRPTIME(date, '%d/%m/%y')::DATE AS w_date,
                TRY_CAST(tmax AS DOUBLE) AS tmax,
                TRY_CAST(tmin AS DOUBLE) AS tmin,
                TRY_CAST(tavg AS DOUBLE) AS tavg,
                precipitation,
                new_snow,
                snow_depth
            FROM read_parquet('{wp}')
        )
        SELECT
            COUNT(*) AS total_days,
            COUNT(DISTINCT w_date) AS distinct_days,
            MIN(w_date) AS min_date,
            MAX(w_date) AS max_date,
            MIN(tmin) AS min_temp_f,
            MAX(tmax) AS max_temp_f,
            ROUND(AVG(tavg), 2) AS avg_temp_f,
            SUM(CASE WHEN UPPER(TRIM(precipitation)) = 'T' THEN 1 ELSE 0 END) AS precip_trace_days,
            SUM(CASE WHEN UPPER(TRIM(new_snow)) = 'T' THEN 1 ELSE 0 END) AS newsnow_trace_days,
            SUM(CASE WHEN UPPER(TRIM(snow_depth)) = 'T' THEN 1 ELSE 0 END) AS snowdepth_trace_days,
            ROUND(AVG(CASE WHEN MONTH(w_date) = 1 THEN tavg END), 1) AS jan_avg_f,
            ROUND(AVG(CASE WHEN MONTH(w_date) = 7 THEN tavg END), 1) AS jul_avg_f
        FROM w
        """
    ).fetchone()

    # Join key coverage check
    join_cov = con.execute(
        f"""
        WITH t AS (
            SELECT CAST(TRY_CAST(started_at AS TIMESTAMP) AS DATE) AS trip_date
            FROM read_parquet('{tp}')
        ),
        w AS (
            SELECT STRPTIME(date, '%d/%m/%y')::DATE AS weather_date
            FROM read_parquet('{wp}')
        )
        SELECT
            COUNT(*) AS total_trips,
            COUNT(w.weather_date) AS matched_trips,
            ROUND(100.0 * COUNT(w.weather_date) / COUNT(*), 4) AS coverage_pct
        FROM t
        LEFT JOIN w ON t.trip_date = w.weather_date
        """
    ).fetchone()

    ratio = meta["trips_csv_mb"] / meta["trips_parquet_mb"] if meta["trips_parquet_mb"] else 0.0

    lines = [
        "# Bronze Layer & Automated Data Profile",
        "",
        f"> **Auto-generated by `src/bronze.py`** at `{meta['ingested_at']}` (ingestion runtime: `{meta['elapsed_sec']:.2f}s` via DuckDB).",
        "",
        "---",
        "",
        "## 1. Bronze Storage & Compression Summary (CSV vs. ZSTD Parquet)",
        "",
        "All raw columns are preserved as `VARCHAR` (`all_varchar=true`) alongside audit metadata (`_bronze_row_id`, `_ingested_at`, `_source_file`) so no malformed record is silently dropped before Silver validation.",
        "",
        "| Table | Source CSV | Raw Size | Bronze Parquet (ZSTD) | Compression | Row Count |",
        "| :--- | :--- | ---: | ---: | ---: | ---: |",
        f"| `bronze_citibike_trips` | `{RAW_TRIPS_CSV.name}` | {meta['trips_csv_mb']:.2f} MB | {meta['trips_parquet_mb']:.2f} MB | **{ratio:.2f}x smaller** | {meta['trips_rows']:,} |",
        f"| `bronze_nyc_weather` | `{RAW_WEATHER_CSV.name}` | {meta['weather_csv_kb']:.2f} KB | {meta['weather_parquet_kb']:.2f} KB | {meta['weather_csv_kb']/meta['weather_parquet_kb']:.2f}x smaller | {meta['weather_rows']:,} |",
        "",
        "---",
        "",
        "## 2. Join-Key Coverage Assessment",
        "",
        "- **Join rule:** `CAST(started_at AS DATE)` (Trips) ⋈ `STRPTIME(date, '%d/%m/%y')::DATE` (Weather)",
        f"- **Matched trips:** `{join_cov[1]:,}` / `{join_cov[0]:,}` (**{join_cov[2]:.2f}% coverage**)",
        f"- **Seasonal date-parsing sanity check (`DD/MM/YY`):** January avg = **{weather_stats[10]}°F** vs. July avg = **{weather_stats[11]}°F** (confirms `DD/MM/YY` parsing is accurate and not swapped with `MM/DD/YY`).",
        "",
        "---",
        "",
        "## 3. Source A Profile — `bronze_citibike_trips`",
        "",
        f"- **Time span:** `{anomalies[13]}` to `{anomalies[14]}`",
        f"- **Duration range (raw):** min = `{anomalies[15]:,}s`, median = `{anomalies[16]:,.0f}s` ({anomalies[16]/60:.1f} min), max = `{anomalies[17]:,}s` ({anomalies[17]/3600:.1f} hrs)",
        "",
        "### Column Completeness & Cardinality",
        "",
        "| Column | Null / Empty Count | Null % | Distinct Values |",
        "| :--- | ---: | ---: | ---: |",
    ]
    for col, n_null, pct, n_dist in trips_nulls:
        lines.append(f"| `{col}` | {n_null:,} | {pct:.3f}% | {n_dist:,} |")

    lines += [
        "",
        "### Categorical Distributions",
        "",
        "| Dimension | Value | Count | Share |",
        "| :--- | :--- | ---: | ---: |",
    ]
    for val, cnt in rideable_dist:
        lines.append(f"| `rideable_type` | `{val}` | {cnt:,} | {100.0*cnt/meta['trips_rows']:.2f}% |")
    for val, cnt in member_dist:
        lines.append(f"| `member_casual` | `{val}` | {cnt:,} | {100.0*cnt/meta['trips_rows']:.2f}% |")

    lines += [
        "",
        "### Monthly Trip Volume (2023)",
        "",
        "| Month | Raw Trip Count |",
        "| :--- | ---: |",
    ]
    for ym, cnt in monthly_dist:
        lines.append(f"| `{ym}` | {cnt:,} |")

    lines += [
        "",
        "### Top Data Quality Anomalies Identified (Inputs to Step 3 Quarantine Rules)",
        "",
        "| Anomaly | Row Count | Share of Bronze | Planned Silver Action |",
        "| :--- | ---: | ---: | :--- |",
        f"| Duplicate `ride_id` | {anomalies[1]:,} | {100.0*anomalies[1]/anomalies[0]:.4f}% | Deduplicate on `ride_id` |",
        f"| Unparseable timestamps | {anomalies[2]:,} | {100.0*anomalies[2]/anomalies[0]:.4f}% | Quarantine (`valid_timestamps`) |",
        f"| Negative duration (`ended_at < started_at`) | {anomalies[3]:,} | {100.0*anomalies[3]/anomalies[0]:.4f}% | Quarantine (`duration_min_60s`) |",
        f"| Zero duration (`ended_at == started_at`) | {anomalies[4]:,} | {100.0*anomalies[4]/anomalies[0]:.4f}% | Quarantine (`duration_min_60s`) |",
        f"| Ultra-short trips (`1–59s`, false starts/re-docks) | {anomalies[5]:,} | {100.0*anomalies[5]/anomalies[0]:.4f}% | Quarantine (`duration_min_60s`) |",
        f"| Long trips (`> 6h`; incl. `{anomalies[7]:,}` `> 24h`) | {anomalies[6]:,} | {100.0*anomalies[6]/anomalies[0]:.4f}% | Quarantine (`duration_max_6h`) |",
        f"| Null `start_station_id` / `start_station_name` | {anomalies[8]:,} | {100.0*anomalies[8]/anomalies[0]:.4f}% | Quarantine (`start_station_present`) |",
        f"| Null `end_station_id` / `end_station_name` | {anomalies[9]:,} | {100.0*anomalies[9]/anomalies[0]:.4f}% | Quarantine (`end_station_present`) |",
        f"| Null `end_lat` / `end_lng` | {anomalies[10]:,} | {100.0*anomalies[10]/anomalies[0]:.4f}% | Quarantine (`valid_coordinates`) |",
        f"| Coordinates outside NYC bounding box (start / end) | {anomalies[11]:,} / {anomalies[12]:,} | {100.0*(anomalies[11]+anomalies[12])/anomalies[0]:.4f}% | Quarantine (`valid_coordinates`) |",
        "",
        "---",
        "",
        "## 4. Source B Profile — `bronze_nyc_weather`",
        "",
        f"- **Date span:** `{weather_stats[2]}` to `{weather_stats[3]}` (`{weather_stats[1]}` distinct days / `{weather_stats[0]}` rows)",
        f"- **Temperature range:** min `{weather_stats[4]}°F`, avg `{weather_stats[6]}°F`, max `{weather_stats[5]}°F`",
        f"- **Non-numeric `\"T\"` (Trace) values:** `precipitation` = **{weather_stats[7]}** days, `new_snow` = **{weather_stats[8]}** days, `snow_depth` = **{weather_stats[9]}** days (handled cleanly in Silver with boolean trace flags + numeric `0.005` in).",
        "",
        "| Column | Null / Empty Count | Null % | Distinct Values |",
        "| :--- | ---: | ---: | ---: |",
    ]
    for col, n_null, pct, n_dist in weather_nulls:
        lines.append(f"| `{col}` | {n_null:,} | {pct:.3f}% | {n_dist:,} |")

    DATA_PROFILE_MD.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return DATA_PROFILE_MD


def run() -> dict:
    """Execute Step 2 end-to-end: Bronze ingestion + automated profiling."""
    con = duckdb.connect()
    try:
        meta = ingest_bronze(con)
        profile_path = generate_data_profile(con, meta)
        meta["profile_path"] = str(profile_path)
        return meta
    finally:
        con.close()


if __name__ == "__main__":
    result = run()
    print(
        f"Bronze complete in {result['elapsed_sec']:.2f}s | "
        f"Trips: {result['trips_rows']:,} ({result['trips_csv_mb']:.1f} MB CSV -> {result['trips_parquet_mb']:.1f} MB Parquet) | "
        f"Weather: {result['weather_rows']:,} rows | "
        f"Profile: {result['profile_path']}"
    )
