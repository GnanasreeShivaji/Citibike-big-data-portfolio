"""Step 6: Estimated ride revenue (financial KPIs) from the Gold star schema.

Applies Citi Bike's published 2023 per-ride fare table (in force Jan 2023 - Jan 3, 2024)
to every validated trip in fact_trips and writes BI-ready revenue marts (Parquet + CSV).

Pricing assumptions (2023):
  Casual (single ride): $4.49 unlock incl. 30 min classic; $0.26/min after 30 min;
                        e-bike adds $0.26/min for the whole ride.
  Member (annual $205): no unlock fee; 45 min classic included; $0.17/min after 45 min;
                        e-bike $0.17/min for the whole ride (Manhattan $3 cap ignored).
  Minutes billed per started minute (CEIL). docked_bike priced as classic.
Scope: usage (per-ride) revenue only. Annual membership fees, day passes and sponsorship
are NOT in the trip data, so they are excluded. All figures are ESTIMATES for a 1M-trip sample.

Run:  .venv/bin/python -m src.revenue
"""

from __future__ import annotations

import time

import duckdb

from src.config import DOCS_DIR, GOLD_CSV_DIR, GOLD_MARTS_DIR, GOLD_STAR_DIR

CASUAL_UNLOCK = 4.49
CASUAL_PER_MIN = 0.26
CASUAL_INCLUDED_MIN = 30
MEMBER_PER_MIN = 0.17
MEMBER_INCLUDED_MIN = 45
REVENUE_MD = DOCS_DIR / "revenue_report.md"


def _export(con: duckdb.DuckDBPyConnection, name: str) -> None:
    con.execute(f"COPY {name} TO '{(GOLD_MARTS_DIR / f'{name}.parquet').as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);")
    con.execute(f"COPY {name} TO '{(GOLD_CSV_DIR / f'{name}.csv').as_posix()}' (FORMAT CSV, HEADER TRUE);")


def run() -> dict:
    t0 = time.perf_counter()
    con = duckdb.connect()
    star = GOLD_STAR_DIR.as_posix()

    # 1. Per-trip estimated fare (one row per validated trip)
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE trip_revenue AS
        WITH t AS (
            SELECT f.*, rb.member_casual, rb.rideable_type,
                   CEIL(f.duration_sec / 60.0) AS billed_min
            FROM read_parquet('{star}/fact_trips/*/*.parquet', hive_partitioning = true) f
            JOIN read_parquet('{star}/dim_rider_bike.parquet') rb USING (rider_bike_key)
        )
        SELECT
            *,
            CASE WHEN member_casual = 'casual' THEN {CASUAL_UNLOCK} ELSE 0 END AS unlock_rev,
            CASE
                WHEN member_casual = 'casual' AND rideable_type = 'electric_bike'
                    THEN billed_min * {CASUAL_PER_MIN}
                WHEN member_casual = 'member' AND rideable_type = 'electric_bike'
                    THEN billed_min * {MEMBER_PER_MIN}
                ELSE 0
            END AS ebike_rev,
            CASE
                WHEN rideable_type <> 'electric_bike' AND member_casual = 'casual'
                    THEN GREATEST(billed_min - {CASUAL_INCLUDED_MIN}, 0) * {CASUAL_PER_MIN}
                WHEN rideable_type <> 'electric_bike' AND member_casual = 'member'
                    THEN GREATEST(billed_min - {MEMBER_INCLUDED_MIN}, 0) * {MEMBER_PER_MIN}
                ELSE 0
            END AS overage_rev
        FROM t;
        """
    )
    con.execute("ALTER TABLE trip_revenue ADD COLUMN est_revenue DOUBLE;")
    con.execute("UPDATE trip_revenue SET est_revenue = unlock_rev + ebike_rev + overage_rev;")

    # 2. Revenue marts (additive: revenue + trip_count -> Revenue per Trip = SUM/SUM)
    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE gold_revenue_monthly AS
        SELECT year_month, member_casual, rideable_type,
               SUM(trip_count) AS trip_count,
               ROUND(SUM(unlock_rev), 2) AS unlock_revenue,
               ROUND(SUM(ebike_rev), 2) AS ebike_minute_revenue,
               ROUND(SUM(overage_rev), 2) AS overage_revenue,
               ROUND(SUM(est_revenue), 2) AS est_revenue,
               SUM(billed_min) AS billed_minutes
        FROM trip_revenue
        GROUP BY ALL ORDER BY year_month, member_casual, rideable_type;
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE gold_revenue_daily AS
        SELECT d.date_key, d.full_date, d.year_month, d.month_name, d.season, d.day_type,
               w.tavg_f, w.precipitation_in, w.temp_band, w.precip_band,
               COALESCE(SUM(r.trip_count), 0) AS trip_count,
               COALESCE(SUM(CASE WHEN r.member_casual = 'casual' THEN r.trip_count END), 0) AS casual_trips,
               ROUND(COALESCE(SUM(r.est_revenue), 0), 2) AS est_revenue,
               ROUND(COALESCE(SUM(CASE WHEN r.member_casual = 'casual' THEN r.est_revenue END), 0), 2) AS casual_revenue,
               ROUND(COALESCE(SUM(CASE WHEN r.member_casual = 'member' THEN r.est_revenue END), 0), 2) AS member_revenue,
               ROUND(COALESCE(SUM(CASE WHEN r.rideable_type = 'electric_bike' THEN r.est_revenue END), 0), 2) AS ebike_revenue
        FROM read_parquet('{star}/dim_date.parquet') d
        JOIN read_parquet('{star}/dim_weather.parquet') w ON d.date_key = w.weather_key
        LEFT JOIN trip_revenue r ON r.date_key = d.date_key
        GROUP BY ALL ORDER BY d.date_key;
        """
    )
    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE gold_revenue_station AS
        SELECT s.station_key, s.station_id, s.station_name, s.avg_lat, s.avg_lng,
               SUM(r.trip_count) AS departures,
               ROUND(SUM(r.est_revenue), 2) AS est_revenue,
               ROUND(SUM(CASE WHEN r.rideable_type = 'electric_bike' THEN r.est_revenue END), 2) AS ebike_revenue,
               ROUND(SUM(CASE WHEN r.member_casual = 'casual' THEN r.est_revenue END), 2) AS casual_revenue
        FROM trip_revenue r
        JOIN read_parquet('{star}/dim_station.parquet') s ON r.start_station_key = s.station_key
        GROUP BY ALL ORDER BY est_revenue DESC;
        """
    )
    for name in ("gold_revenue_monthly", "gold_revenue_daily", "gold_revenue_station"):
        _export(con, name)

    # 3. Reconciliation: every mart must sum to the same total
    totals = [
        con.execute(f"SELECT ROUND(SUM(est_revenue), 0) FROM {n}").fetchone()[0]
        for n in ("trip_revenue", "gold_revenue_monthly", "gold_revenue_daily", "gold_revenue_station")
    ]
    assert len(set(totals)) == 1, f"Revenue marts do not reconcile: {totals}"

    seg = con.execute(
        """
        SELECT member_casual, rideable_type, SUM(trip_count), ROUND(SUM(est_revenue), 0),
               ROUND(SUM(est_revenue) / SUM(trip_count), 2)
        FROM gold_revenue_monthly GROUP BY ALL ORDER BY 4 DESC
        """
    ).fetchall()
    total_rev, total_trips = con.execute("SELECT SUM(est_revenue), SUM(trip_count) FROM trip_revenue").fetchone()
    month = con.execute(
        "SELECT year_month, ROUND(SUM(est_revenue),0) FROM gold_revenue_monthly GROUP BY 1 ORDER BY 1"
    ).fetchall()
    band = con.execute(
        """
        SELECT temp_band, COUNT(*) AS days, ROUND(SUM(est_revenue) / COUNT(*), 0) AS rev_per_day
        FROM gold_revenue_daily GROUP BY 1 ORDER BY rev_per_day
        """
    ).fetchall()
    top = con.execute("SELECT station_name, departures, est_revenue FROM gold_revenue_station LIMIT 10").fetchall()

    # 4. Markdown report
    L = [
        "# Revenue Report — Estimated 2023 Ride Revenue (1M-Trip Sample)",
        "",
        "> **Estimate.** Built by applying Citi Bike's 2023 published per-ride fares to each validated trip "
        "in `fact_trips`. Excludes annual membership fees ($205/yr), day passes and sponsorship (not in the data). "
        "Member e-bike Manhattan $3 cap ignored. Logic: `src/revenue.py`.",
        "",
        "## Pricing Assumptions (2023)",
        "",
        "| Rider | Unlock | Classic included | Overage | E-bike |",
        "| :--- | ---: | ---: | ---: | ---: |",
        f"| Casual | ${CASUAL_UNLOCK} | {CASUAL_INCLUDED_MIN} min | ${CASUAL_PER_MIN}/min | ${CASUAL_PER_MIN}/min whole ride |",
        f"| Member | $0 | {MEMBER_INCLUDED_MIN} min | ${MEMBER_PER_MIN}/min | ${MEMBER_PER_MIN}/min whole ride |",
        "",
        f"## Headline: **${total_rev:,.0f}** from **{total_trips:,}** trips (avg **${total_rev/total_trips:.2f}/trip**)",
        "",
        "| Segment | Trips | Est. Revenue | Revenue / Trip | Share of Revenue |",
        "| :--- | ---: | ---: | ---: | ---: |",
    ]
    for m, r, n, rev, rpt in seg:
        L.append(f"| {m} · {r} | {n:,} | ${rev:,.0f} | ${rpt:.2f} | {100*rev/total_rev:.1f}% |")
    L += ["", "## Monthly Revenue", "", "| Month | Est. Revenue |", "| :--- | ---: |"]
    L += [f"| {m} | ${v:,.0f} |" for m, v in month]
    L += ["", "## Revenue per Day by Temperature Band", "", "| Temp Band | Days | Avg Revenue / Day |", "| :--- | ---: | ---: |"]
    L += [f"| {b} | {d} | ${v:,.0f} |" for b, d, v in band]
    L += ["", "## Top 10 Revenue Stations (by start station)", "", "| Station | Departures | Est. Revenue |", "| :--- | ---: | ---: |"]
    L += [f"| {s} | {d:,} | ${v:,.0f} |" for s, d, v in top]
    L += ["", f"Reconciliation: trip-level, monthly, daily and station marts all total **${totals[0]:,.0f}** ✅", ""]
    REVENUE_MD.write_text("\n".join(L), encoding="utf-8")

    return {"elapsed_sec": time.perf_counter() - t0, "total_revenue": total_rev, "trips": total_trips}


if __name__ == "__main__":
    res = run()
    print(f"Revenue OK ({res['elapsed_sec']:.2f}s): ${res['total_revenue']:,.0f} from {res['trips']:,} trips")
