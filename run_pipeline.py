"""Single-command idempotent orchestrator for the NYC Citi Bike Medallion pipeline.

Usage:
    .venv/bin/python run_pipeline.py                                  # Bronze -> Silver -> Gold
    .venv/bin/python run_pipeline.py --with-spark                     # Also run PySpark benchmark
    .venv/bin/python run_pipeline.py --upload-s3 s3://bucket/data/    # Also sync data/ to AWS S3
"""

from __future__ import annotations

import argparse
import time

from src import bronze, gold, silver
from src.config import DATA_DIR


def _upload_data_to_s3(s3_uri: str) -> int:
    """Upload generated Medallion layers under data/ to an S3 URI using boto3."""
    try:
        import boto3
    except ImportError as exc:
        raise SystemExit(
            "boto3 is required for --upload-s3. Install it with: uv add boto3"
        ) from exc

    if not s3_uri.startswith("s3://"):
        raise ValueError(f"Expected s3:// URI, got: {s3_uri}")

    bucket_and_prefix = s3_uri[5:].strip("/")
    parts = bucket_and_prefix.split("/", 1)
    bucket = parts[0]
    prefix = parts[1].rstrip("/") if len(parts) > 1 else ""

    s3 = boto3.client("s3")
    uploaded = 0
    for file_path in sorted(DATA_DIR.rglob("*")):
        if file_path.is_file() and not file_path.name.startswith("."):
            rel = file_path.relative_to(DATA_DIR).as_posix()
            key = f"{prefix}/{rel}" if prefix else rel
            s3.upload_file(str(file_path), bucket, key)
            uploaded += 1
    return uploaded


def main(with_spark: bool = False, upload_s3: str | None = None) -> None:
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

    if upload_s3:
        print(f"\n[Cloud] Uploading data/ Medallion layers to {upload_s3}...")
        t_s3 = time.perf_counter()
        count = _upload_data_to_s3(upload_s3)
        print(f"  -> S3 Upload OK ({time.perf_counter() - t_s3:.2f}s): {count} files uploaded.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the NYC Citi Bike Medallion pipeline.")
    parser.add_argument(
        "--with-spark",
        action="store_true",
        help="Also run the PySpark scale-out comparison benchmark.",
    )
    parser.add_argument(
        "--upload-s3",
        type=str,
        default=None,
        help="Optional S3 destination URI (e.g. s3://my-bucket/data/) to upload generated layers via boto3.",
    )
    args = parser.parse_args()
    main(with_spark=args.with_spark, upload_s3=args.upload_s3)
