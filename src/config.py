"""Centralized relative paths and constants for the NYC Citi Bike Medallion pipeline."""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Raw source files
RAW_TRIPS_CSV = PROJECT_ROOT / "sample_citibike_2023.csv"
RAW_WEATHER_CSV = PROJECT_ROOT / "nyc_temperature.csv"

# Medallion lakehouse directories
DATA_DIR = PROJECT_ROOT / "data"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
QUARANTINE_DIR = DATA_DIR / "quarantine"
GOLD_DIR = DATA_DIR / "gold"
GOLD_STAR_DIR = GOLD_DIR / "star_schema"
GOLD_MARTS_DIR = GOLD_DIR / "marts"
GOLD_CSV_DIR = GOLD_DIR / "bi_csv"

# Documentation & auto-generated reports
DOCS_DIR = PROJECT_ROOT / "docs"
DATA_PROFILE_MD = DOCS_DIR / "data_profile.md"
DATA_QUALITY_REPORT_MD = DOCS_DIR / "data_quality_report.md"
GOLD_SCHEMA_MD = DOCS_DIR / "gold_schema.md"

# Bronze Parquet paths
BRONZE_TRIPS_PARQUET = BRONZE_DIR / "bronze_citibike_trips.parquet"
BRONZE_WEATHER_PARQUET = BRONZE_DIR / "bronze_nyc_weather.parquet"

# Silver & Quarantine paths
SILVER_TRIPS_DIR = SILVER_DIR / "silver_trips"
SILVER_WEATHER_PARQUET = SILVER_DIR / "silver_weather.parquet"
QUARANTINE_TRIPS_PARQUET = QUARANTINE_DIR / "quarantine_trips.parquet"
DQ_SUMMARY_PARQUET = QUARANTINE_DIR / "dq_rule_summary.parquet"

# Validation thresholds (documented in ADR-002)
MIN_DURATION_SEC = 60          # Exclude false starts / instant re-docks (< 1 min)
MAX_DURATION_SEC = 6 * 3600    # Exclude unreturned / lost bikes (> 6 hours)
TRACE_PRECIP_INCHES = 0.005    # Numeric convention for NOAA "T" (Trace < 0.01 in)
NYC_LAT_MIN, NYC_LAT_MAX = 40.40, 41.00
NYC_LNG_MIN, NYC_LNG_MAX = -74.30, -73.60
VALID_RIDEABLE_TYPES = ("classic_bike", "electric_bike", "docked_bike")
VALID_MEMBER_TYPES = ("member", "casual")
TARGET_YEAR = 2023
