# NYC Citi Bike 2023 & Weather — Medallion Lakehouse Portfolio Project

**Course:** Big Data & Business Intelligence (`BST-CS4BD-08`, SRH University)  
**Stack:** Python 3.12 (`uv`), **DuckDB 2.0** (primary engine), **Apache Parquet (ZSTD + Hive partitioning)**, **PySpark 4.3** (scale-out benchmark), **pytest** (automated data contract), **AWS S3** (cloud Medallion lakehouse storage), **Google Looker Studio** (5-page dark-theme BI dashboard).

---

## Live Interactive Dashboard (Google Looker Studio)

- **[Open 5-Page Dark-Theme Dashboard](https://datastudio.google.com/reporting/1b088d8e-dfdf-48bd-8b6c-23987a0be448)** *(Pages: Executive · Commute & Fleet · Rebalancing · Weather & Season · Data Quality)*
- Full build specification & calculated fields: [docs/looker_studio_guide.md](docs/looker_studio_guide.md)

---

## Business Question

> *"To help NYC Citi Bike Operations Managers optimize daily bike rebalancing and e-bike fleet allocation, we measure daily and hourly trip volume, net station flow imbalance, median trip duration, and e-bike trip share by station, rider type (`member` vs. `casual`), and weather band across Jan–Dec 2023, using Citi Bike 2023 trip records (`1,000,000` rows) and NYC daily weather observations (`365` days)."*

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Raw["Raw CSV Sources"]
        R1["sample_citibike_2023.csv<br/>1M trips · 188.2 MB"]
        R2["nyc_temperature.csv<br/>365 days · 13 KB"]
    end

    subgraph Bronze["Bronze (Immutable ZSTD Parquet)"]
        B1["bronze_citibike_trips.parquet<br/>43.5 MB (4.33x smaller)"]
        B2["bronze_nyc_weather.parquet<br/>all_varchar + audit cols"]
    end

    subgraph SilverQ["Silver & Quarantine (11 DQ Rules)"]
        S1["silver_trips/<br/>965,899 rows (96.59%)<br/>Hive partitioned: year_month"]
        S2["silver_weather.parquet<br/>365 days · ISO dates · Trace flags"]
        Q1["quarantine_trips.parquet<br/>34,101 rows (3.41%) · failed_rules[]"]
    end

    subgraph Gold["Gold (Star Schema + BI Marts)"]
        GS["Star Schema:<br/>fact_trips + dim_date, dim_weather,<br/>dim_station (2,204), dim_rider_bike"]
        GM["BI Marts (Parquet + CSV):<br/>gold_daily_kpis<br/>gold_station_rebalancing_annual/monthly<br/>gold_hourly_weather_patterns"]
    end

    subgraph QA["Verification & Scale-Out"]
        PT["pytest Suite (8/8 PASS · 0.14s)"]
        SP["PySpark 4.3 Benchmark<br/>BroadcastHashJoin · 100% Parity"]
    end

    R1 --> B1
    R2 --> B2
    B1 --> S1
    B1 --> Q1
    B2 --> S2
    S1 --> GS
    S2 --> GS
    GS --> GM
    GM --> PT
    B1 -. "ADR-001 Benchmark" .-> SP
```

---

## Verified Engineering & Analytical Highlights

| Metric / Finding | Verified Result | Source |
| :--- | :--- | :--- |
| **End-to-End Pipeline Runtime** | **`2.26s`** (`Bronze 1.10s` → `Silver 0.71s` → `Gold 0.23s`) | `run_pipeline.py` |
| **Storage Compression (CSV → Parquet)** | **`4.33×` smaller** (`188.24 MB` → `43.45 MB` ZSTD Parquet) | [docs/data_profile.md](docs/data_profile.md) |
| **Row Conservation & Join Coverage** | `965,899` Silver + `34,101` Quarantine == **`1,000,000` Bronze** (`100.00%` weather join) | [docs/data_quality_report.md](docs/data_quality_report.md) |
| **DuckDB vs. PySpark Benchmark** | DuckDB **`8.0×` faster locally** (`1.01s` vs. `8.04s`) with **100% exact row parity** & verified `BroadcastHashJoin` | [docs/adrs/ADR-001.md](docs/adrs/ADR-001.md) |
| **Upstream Bug Caught & Fixed** | Normalized `91` float-truncated station IDs (`6948.1` → `6948.10`, `43,045` endpoints), unifying `2,293` → `2,204` stations and eliminating fake `±890` imbalances | [docs/adrs/ADR-002.md](docs/adrs/ADR-002.md) |
| **Known-Event Veracity Finding** | Cross-checking NYC's **2023-09-29 flash flood** (`1,344` trips) & **Ophelia** (`957` trips) proved `nyc_temperature.csv` captures seasonal temperature accurately (`1,767` Freezing → `3,298` Hot trips/day) but has misaligned daily precipitation dates | [docs/gold_schema.md](docs/gold_schema.md) |
| **Automated Data Contract** | **8 / 8 `pytest` checks passing** in `0.14s` | [tests/test_pipeline.py](tests/test_pipeline.py) |

---

## Repository Structure

```text
portfolio_citi_bikes/
├── run_pipeline.py                  # Single-command idempotent orchestrator (--with-spark optional)
├── pyproject.toml                   # uv / Python 3.12 dependencies (DuckDB, PyArrow, PySpark, pytest)
├── src/
│   ├── config.py                    # Centralized relative paths & validation thresholds
│   ├── bronze.py                    # Step 2: Raw CSV -> immutable ZSTD Parquet + data profiler
│   ├── silver.py                    # Step 3: 11 DQ rules, station-ID normalization, Quarantine + DQ report
│   ├── gold.py                      # Step 4: Kimball Star Schema + 4 BI marts (Parquet & CSV)
│   └── spark_benchmark.py           # Step 5: PySpark 4.3 scale-out comparison & parity benchmark
├── tests/
│   └── test_pipeline.py             # 8 automated reconciliation, schema, & BI-parity tests
├── docs/
│   ├── project_proposal.md          # Business question, Heilmeier 7, KPI cards, Premortem risk register
│   ├── data_profile.md              # Auto-generated Bronze profiling report
│   ├── data_quality_report.md       # Auto-generated Silver/Quarantine reconciliation report
│   ├── gold_schema.md               # Star schema ER diagram, grain statements & analytical insights
│   ├── governance_pack.md           # Datasheets, privacy/bias audit, data contract & AI note
│   ├── presentation_outline.md      # 10-minute final presentation script & Q&A prep
│   └── adrs/
│       ├── ADR-001.md               # Storage format, DuckDB vs. PySpark benchmark & Cloud/NoSQL path
│       └── ADR-002.md               # Timezone, Trace weather, duration rules, station-ID fix & veracity
└── data/                            # Generated Medallion layers (gitignored)
    ├── bronze/                      # bronze_citibike_trips.parquet, bronze_nyc_weather.parquet
    ├── silver/                      # silver_trips/year_month=YYYY-MM/, silver_weather.parquet
    ├── quarantine/                  # quarantine_trips.parquet, dq_rule_summary.parquet
    └── gold/
        ├── star_schema/             # fact_trips/ + dim_date, dim_weather, dim_station, dim_rider_bike
        ├── marts/                   # Pre-aggregated ZSTD Parquet KPI marts
        └── bi_csv/                  # Ready-to-import CSVs for Power BI / Looker Studio / Tableau
```

---

## Quickstart

### 1. Setup Environment (`uv`)
```bash
uv sync --python 3.12
```

### 2. Run End-to-End Medallion Pipeline (DuckDB)
```bash
.venv/bin/python run_pipeline.py
```

### 3. Run Automated Data-Quality Tests (`pytest`)
```bash
.venv/bin/pytest -v
```

### 4. Run PySpark Scale-Out Comparison Benchmark *(requires OpenJDK 17+)*
```bash
.venv/bin/python run_pipeline.py --with-spark
# or standalone:
.venv/bin/python -m src.spark_benchmark
```

### 5. Sync Medallion Layers to AWS S3 *(optional)*
Configure AWS credentials once via `aws configure`, then sync `data/` (`bronze/`, `silver/`, `quarantine/`, `gold/`):
```bash
# Option A: AWS CLI
aws s3 sync data/ s3://<your-bucket-name>/data/

# Option B: Python pipeline flag (requires boto3)
.venv/bin/python run_pipeline.py --upload-s3 s3://<your-bucket-name>/data/
```

---

## Connecting Gold Marts to Power BI / Looker Studio / Tableau

Import the four CSVs in `data/gold/bi_csv/` (or Parquet files in `data/gold/marts/`). Always compute ratios in your semantic layer using **additive `SUM / SUM`** measures (never `AVG` of pre-computed percentages):

- **Total Trips:** `SUM(trip_count)`
- **E-Bike Share (%):** `DIVIDE(SUM(ebike_trips), SUM(trip_count))`
- **Member Share (%):** `DIVIDE(SUM(member_trips), SUM(trip_count))`
- **Weighted Mean Duration (min):** `DIVIDE(SUM(total_duration_sec), SUM(trip_count) * 60)`
- **Net Station Flow:** `SUM(arrivals) - SUM(departures)`
- **Station Imbalance (%):** `DIVIDE(SUM(arrivals) - SUM(departures), SUM(arrivals) + SUM(departures))`
