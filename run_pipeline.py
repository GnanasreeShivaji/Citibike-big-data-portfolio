"""Single-command idempotent orchestrator for the NYC Citi Bike Medallion pipeline.

Usage:
    .venv/bin/python run_pipeline.py               # Run Bronze -> Silver/Quarantine -> Gold
    .venv/bin/python run_pipeline.py --with-spark  # Also run PySpark scale-out benchmark
"""

from __future__ import annotations

import argparse
import time

from src import bronze, gold, silver


def main(with_spark: bool = False) -> None:
    t_start = time.perf_counter()
    print("=" * 70)
    print("NYC Citi Bike 2023 Medallion Lakehouse Pipeline (DuckDB + Parquet)")
    print("=" * 70)

    print("\n[1/3] Running Bronze ingestion & automated data profiling...")
    b_res = bronze.run()
    print(
        f"  -> Bronze OK ({b_res['elapsed_sec']:.2f}s): "
        f"{b_res['trips_rows']:,} trips ({b_res['trips_csv_mb']:.1f} MB CSV -> "
        f"{b_res['trips_parquet_mb']:.1f} MB Parquet), {b_res['weather_rows']} weather days"
    )

    print("\n[2/3] Running Silver validation, Quarantine split & DQ report...")
    s_res = silver.run()
    st = s_res["trips"]
    print(
        f"  -> Silver OK ({s_res['elapsed_sec']:.2f}s): "
        f"{st['silver_rows']:,} passed ({st['pass_rate_pct']:.2f}%) + "
        f"{st['quarantine_rows']:,} quarantined ({st['quarantine_rate_pct']:.2f}%) "
        f"== {st['bronze_rows']:,} Bronze"
    )

    print("\n[3/3] Building Gold Star Schema & BI-ready KPI marts (Parquet + CSV)...")
    g_res = gold.run()
    print(
        f"  -> Gold OK ({g_res['elapsed_sec']:.2f}s): "
        f"fact_trips={g_res['star']['fact_trips']:,}, "
        f"dim_station={g_res['star']['dim_station']:,}, "
        f"marts={len(g_res['marts'])} (Parquet + CSV)"
    )

    total_duck = time.perf_counter() - t_start
    print(f"\nEnd-to-end DuckDB pipeline completed in {total_duck:.2f}s.")

    if with_spark:
        print("\n[Bonus] Running PySpark scale-out comparison benchmark...")
        from src import spark_benchmark

        sp_res = spark_benchmark.run()
        print(
            f"  -> PySpark OK ({sp_res['spark_total_sec']:.2f}s vs DuckDB {sp_res['duckdb_total_sec']:.2f}s): "
            f"Silver rows match = {sp_res['rows_match']} ({sp_res['spark_silver_rows']:,})"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the NYC Citi Bike Medallion pipeline.")
    parser.add_argument(
        "--with-spark",
        action="store_true",
        help="Also run the PySpark scale-out comparison benchmark.",
    )
    args = parser.parse_args()
    main(with_spark=args.with_spark)
