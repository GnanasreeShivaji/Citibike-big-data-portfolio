# NYC Citi Bike 2023 Operations & Weather Intelligence

An end-to-end Big Data and Business Intelligence platform for analysing NYC Citi Bike ridership demand, station rebalancing imbalances, e-bike fleet adoption, and seasonal weather elasticity across 2023.

## 1. Project Overview

NYC Citi Bike 2023 Operations & Weather Intelligence integrates 1,000,000 NYC Citi Bike trip records with 365 daily NYC Central Park weather observations.

The platform implements a hybrid local-cloud analytical architecture, combining reproducible Medallion data engineering, Kimball dimensional modelling, AWS S3 cloud object storage, cross-engine DuckDB vs. Apache Spark benchmarking, automated data-contract testing, and a 5-page interactive Google Looker Studio dashboard.

## 2. Business Objectives

- Measure daily, monthly, and hourly Citi Bike trip demand across 2023.
- Identify chronic deficit (restocking) and surplus (dock-clearing) stations via net station flow (`Arrivals - Departures`).
- Compare weekday commuter peaks against weekend leisure ridership patterns.
- Evaluate e-bike adoption (`classic_bike` vs. `electric_bike` vs. `docked_bike`) across seasons and rider segments (`member` vs. `casual`).
- Quantify temperature elasticity across freezing, cold, mild, warm, and hot weather bands.
- Enforce auditable data quality with explicit quarantine tracking and cross-engine analytical parity.

**Business Question:**

> *"To help NYC Citi Bike Operations Managers optimize daily bike rebalancing and e-bike fleet allocation, we measure daily and hourly trip volume, net station flow imbalance, trip duration, and e-bike share by station, rider segment (`member` vs. `casual`), and weather band across Jan–Dec 2023, using Citi Bike 2023 trip records and NYC daily weather observations."*

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.12 | Data engineering and pipeline orchestration |
| uv | Dependency and virtual environment management |
| DuckDB 2.0.1 | Primary vectorized analytical processing and warehouse engine |
| Apache Parquet (ZSTD) | Columnar analytical storage with Hive `year_month` partitioning |
| AWS S3 | Cloud Medallion object storage (`citi-bike-portfolio-data-lake`) |
| Apache Spark 4.3.0 (PySpark) | Scale-out parity verification and performance benchmarking |
| Google Looker Studio | 5-page dark-theme interactive business intelligence dashboard |
| pytest 9.2.0 | Automated data quality, reconciliation, and schema testing |
| Git and GitHub | Version control and portfolio delivery |

## 4. System Architecture

The platform implements a hybrid local-cloud, batch-oriented Medallion architecture:

- **Bronze:** Immutable raw CSV ingestion into ZSTD-compressed Parquet (`all_varchar=true`) stamped with ingestion audit metadata (`_bronze_row_id`, `_ingested_at`, `_source_file`).
- **Silver & Quarantine:** Type standardisation, `DD/MM/YY` date parsing, NOAA `"T"` trace precipitation flags, trailing-zero station-ID normalisation (`6948.1` → `6948.10`), deduplication on `ride_id`, and 11 explicit validation rules splitting clean trips from quarantined records.
- **Gold:** Kimball Star Schema (`fact_trips` + 4 conformed dimensions) and 7 additive BI-ready KPI marts exported in both Parquet and CSV.

AWS S3 (`s3://citi-bike-portfolio-data-lake/data/`) stores the generated Medallion layers (`bronze/`, `silver/`, `quarantine/`, `gold/`) via `aws s3 sync` or the optional `--upload-s3` (`boto3`) pipeline flag, while Google Looker Studio connects to the Gold BI CSV exports.

```mermaid
flowchart LR
    subgraph Sources["1. Raw Sources"]
        S1["sample_citibike_2023.csv<br/>(1,000,000 trips · 188.24 MB)"]
        S2["nyc_temperature.csv<br/>(365 days · 13.00 KB)"]
    end

    subgraph Bronze["2. Bronze (Immutable ZSTD Parquet)"]
        B1["bronze_citibike_trips.parquet<br/>(43.45 MB · 4.33x compression)"]
        B2["bronze_nyc_weather.parquet<br/>(7.38 KB · all_varchar)"]
    end

    subgraph SilverQ["3. Silver & Quarantine (11 DQ Rules)"]
        SV1["silver_trips/<br/>965,899 rows (96.59%)<br/>Hive partitioned: year_month"]
        SV2["silver_weather.parquet<br/>365 days · ISO dates · Trace flags"]
        Q1["quarantine_trips.parquet<br/>34,101 rows (3.41%) · failed_rules[]"]
    end

    subgraph Gold["4. Gold Warehouse & Cloud"]
        G1["Star Schema:<br/>fact_trips + dim_date, dim_weather,<br/>dim_station (2,204), dim_rider_bike"]
        G2["7 Additive BI Marts<br/>(Parquet + CSV)"]
        S3["AWS S3 Data Lake<br/>s3://citi-bike-portfolio-data-lake/data/"]
    end

    subgraph BI["5. BI & Verification"]
        LS["Google Looker Studio<br/>(5-Page Dark Dashboard)"]
        PT["pytest Suite (8/8 PASS)"]
        SP["PySpark 4.3 Benchmark<br/>(100% Parity)"]
    end

    S1 --> B1
    S2 --> B2
    B1 --> SV1
    B1 --> Q1
    B2 --> SV2
    SV1 --> G1
    SV2 --> G1
    G1 --> G2
    G2 --> LS
    G2 --> S3
    G2 --> PT
    B1 -. "ADR-001 Benchmark" .-> SP
```

See [docs/project_proposal.md](docs/project_proposal.md) and [docs/adrs/ADR-001.md](docs/adrs/ADR-001.md) for the complete architecture design and rationale.

## 5. Data Sources

| Source | Dataset | Format | Volume |
|---|---|---|---|
| Lyft / NYC Citi Bike System Data | 2023 Trip Sample (`sample_citibike_2023.csv`) | CSV | 1,000,000 rows (188.24 MB) |
| NOAA / NYC Central Park Climate | 2023 Daily Weather (`nyc_temperature.csv`) | CSV | 365 rows (13.00 KB) |

- **Time Coverage:** `2023-01-01` to `2023-12-31` (all 365 calendar days).
- **Join Key Coverage:** `1,000,000 / 1,000,000` trips (**100.00%**) match daily weather on `trip_date = weather_date`.

## 6. Dataset Summary

| Metric | Value |
|---|---:|
| Raw Bronze trip records | 1,000,000 |
| Raw Bronze daily weather records | 365 |
| Validated Silver / Gold trip records (`fact_trips`) | 965,899 (96.59%) |
| Quarantined trip records (`quarantine_trips`) | 34,101 (3.41%) |
| Canonical Citi Bike stations (`dim_station`) | 2,204 |
| Monthly Hive partitions (`2023-01` to `2023-12`) | 12 |
| Average daily sample trips | 2,646.3 |
| Overall member share | 81.24% |
| Overall e-bike share | 9.94% |
| Mean / Median trip duration | 13.28 min / 9.30 min |

*Note: `sample_citibike_2023.csv` is a 1,000,000-row sample of 2023 NYC Citi Bike activity; analytical findings emphasize relative shares, ratios, and directional station rankings.*

## 7. Dimensional Data Model

The Gold analytical warehouse implements a Kimball Star Schema (`data/gold/star_schema/`).

**Dimension tables:**
- `dim_date` (365 rows — 1 row = 1 calendar day in 2023, with seasons & US federal holidays)
- `dim_weather` (365 rows — 1 row = 1 daily NYC weather observation, with temperature/precipitation bands and trace flags)
- `dim_station` (2,204 rows — 1 row = 1 canonical `station_id`, role-played for both start and end docks)
- `dim_rider_bike` (5 rows — 1 row = 1 `(member_casual, rideable_type)` combination)

**Fact & KPI Mart tables:**
- `fact_trips` (965,899 rows — 1 row = 1 validated trip, Hive-partitioned by `year_month`)
- `gold_daily_kpis` (365 rows), `gold_station_rebalancing_annual` (2,204 rows), `gold_station_rebalancing_monthly` (22,738 rows), `gold_hourly_weather_patterns` (1,773 rows), `gold_rider_bike_summary` (112 rows), `gold_dq_rule_summary` (11 rows), `gold_dq_monthly_pass_rate` (12 rows)

```mermaid
erDiagram
    dim_date ||--o{ fact_trips : date_key
    dim_weather ||--o{ fact_trips : weather_key
    dim_station ||--o{ fact_trips : start_station_key
    dim_station ||--o{ fact_trips : end_station_key
    dim_rider_bike ||--o{ fact_trips : rider_bike_key
```

See [docs/gold_schema.md](docs/gold_schema.md) for full table schemas, grain statements, and analytical insights.

## 8. Looker Studio Dashboard

The interactive dark-theme **Google Looker Studio** report contains **five pages** connected strictly to the pre-aggregated Gold BI CSV exports (`data/gold/bi_csv/`), computing all ratios via additive `SUM / SUM` measures:

1. **Executive:** 5 top KPI scorecards (`965,899` Valid Trips, `2,646` Avg Daily Trips, `9.9%` E-Bike Share %, `81.2%` Member Share %, `13.3` Mean Duration), Monthly Trip Volume vs. Avg Temperature combo chart, Seasonal summary table, `season` filter, and Member vs. Casual seasonal chart.
2. **Commute & Fleet:** Weekday (`17:00`) vs. Weekend (`14:00`) hourly demand curve, Rider Segment duration comparison, `day_type` filter, Rider Segment Mix, and Fleet Mix by Bike Type.
3. **Rebalancing:** 4 KPI cards (`2,204` Active Stations, `104` Chronic Deficit, `116` Chronic Surplus, `0` Global Net Flow Check), Top 10 Deficit & Top 10 Surplus horizontal bar charts, `rebalancing_status` & `station_name` filters, NYC Station Imbalance Map, and Action List table.
4. **Weather & Season:** `Temperature Band × Day Type` pivot table (`1,767.1` Freezing → `3,297.9` Hot trips/day), grouped column chart, 365-day weather context table, and Source Veracity Audit callout.
5. **Data Quality:** 4 Reconciliation KPI cards (`1,000,000` Bronze → `965,899` Silver + `34,101` Quarantine, `96.59%` Pass Rate), Quarantined Rows by Validation Rule bar chart, Monthly Pass Rate Stability line chart (`96.09%–97.08%`), and Pipeline Lineage & Semantic Rules summary.

**Live Dashboard Link:**
- [NYC Citi Bike 2023 Operations & Weather Analytics (Google Looker Studio)](https://datastudio.google.com/reporting/1b088d8e-dfdf-48bd-8b6c-23987a0be448)

See [docs/looker_studio_guide.md](docs/looker_studio_guide.md) for the complete layout specification and calculated-field formulas.

## 9. Scalability and Performance Benchmarking

DuckDB `2.0.1` and Apache Spark (`PySpark 4.3.0` on OpenJDK 17, `local[*]`, AQE enabled) were benchmarked on the identical 1,000,000-row Bronze Parquet workload (`src/spark_benchmark.py`):

| Engine | Startup | Silver + Gold Job | Total Runtime | Relative Local Speed | BroadcastHashJoin | Exact Result Parity |
|---|---:|---:|---:|---:|---:|---|
| **DuckDB 2.0.1** | `< 0.05s` | `1.01s` *(incl. Parquet/CSV/docs)* | **`1.01s`** | **`8.0x faster`** | Vectorized Hash Join | `965,899` Silver / `34,101` Quarantine |
| **PySpark 4.3.0** | `2.35s` | `5.69s` | `8.04s` | `1.0x` baseline | `True` (verified in plan) | `965,899` Silver / `34,101` Quarantine (**100% Match**) |

This empirical comparison justifies DuckDB as the primary local engine for `< 5 GB` data while proving Spark SQL portability for multi-year (`> 50 GB`) cloud scale-out (documented in [docs/adrs/ADR-001.md](docs/adrs/ADR-001.md)).

## 10. Data Quality and Validation

The pipeline enforces 11 explicit validation rules in `src/silver.py` and 8 automated assertions in `tests/test_pipeline.py`:

- Exact row conservation (`Bronze 1,000,000 == Silver 965,899 + Quarantine 34,101`).
- Zero duplicate `ride_id` values and valid enum domain checks (`rideable_type`, `member_casual`).
- Duration bounds enforcement (`60s <= duration_sec <= 21,600s`), isolating `30,437` false starts / negative / zero-second trips and `1,581` unreturned-bike trips (`> 6h`).
- Non-null station metadata and NYC bounding-box coordinate validation (`40.40–41.00`, `-74.30 to -73.60`).
- Trailing-zero station-ID normalisation (`91` float-truncated IDs across `43,045` endpoints fixed, unifying `2,293` → `2,204` canonical stations).
- Seasonal date-parsing sanity test (`July avg 81.5°F > January avg 33.2°F`) and global station flow conservation (`SUM(departures) == SUM(arrivals)`, `SUM(net_flow) == 0`).

All **8 / 8 `pytest` warehouse tests** pass in `< 0.35s`. See [docs/data_quality_report.md](docs/data_quality_report.md).

## 11. Project Structure

```text
portfolio_citi_bikes/
├── data/                            # Generated Medallion layers (excluded from Git)
│   ├── bronze/                      # Immutable raw ZSTD Parquet + audit columns
│   ├── silver/                      # Cleaned partitioned trips + weather
│   ├── quarantine/                  # Rejected records tagged with failed_rules[]
│   └── gold/
│       ├── star_schema/             # fact_trips/ + dim_date, dim_weather, dim_station, dim_rider_bike
│       ├── marts/                   # Pre-aggregated ZSTD Parquet KPI marts
│       └── bi_csv/                  # Ready-to-import CSVs for Looker Studio / Power BI
├── docs/
│   ├── adrs/                        # ADR-001 (Engine/Storage) & ADR-002 (DQ/Veracity)
│   ├── project_proposal.md          # Business question, Heilmeier 7, KPI tree & Premortem
│   ├── data_profile.md              # Auto-generated Bronze profiling report
│   ├── data_quality_report.md       # Auto-generated Silver/Quarantine reconciliation
│   ├── gold_schema.md               # Star schema ER diagram, grains & insights
│   ├── looker_studio_guide.md       # 5-page dark-theme dashboard specification
│   ├── governance_pack.md           # Datasheets, privacy/bias audit & AI verification note
│   └── presentation_outline.md      # 10-minute presentation script & Q&A prep
├── src/
│   ├── config.py                    # Centralised paths and validation thresholds
│   ├── bronze.py                    # Bronze ingestion and automated profiler
│   ├── silver.py                    # Silver/Quarantine split and DQ report generator
│   ├── gold.py                      # Star schema, additive BI marts & docs generator
│   └── spark_benchmark.py           # PySpark vs. DuckDB scale-out parity benchmark
├── tests/
│   └── test_pipeline.py             # 8 automated data-contract & reconciliation tests
├── run_pipeline.py                  # Single-command pipeline orchestrator (--with-spark, --upload-s3)
├── pyproject.toml                   # Project dependencies
├── uv.lock                          # Locked dependency graph
└── README.md
```

## 12. Reproducing the Core Pipeline

### Prerequisites

- Python 3.12 and `uv`
- Git
- OpenJDK 17+ *(optional, only required for `--with-spark` benchmark)*
- AWS CLI / IAM credentials *(optional, only required for S3 sync)*
- Raw CSV files in project root (`sample_citibike_2023.csv` and `nyc_temperature.csv`)

### Clone the Repository & Install Dependencies

```bash
git clone https://github.com/GnanasreeShivaji/Citibike-big-data-portfolio.git
cd Citibike-big-data-portfolio
uv sync --python 3.12
```

### Execute the Core Medallion Pipeline

```bash
.venv/bin/python run_pipeline.py
```

### Execute Automated Warehouse & Data-Quality Tests

```bash
.venv/bin/pytest -v
```

### Execute the PySpark Scale-Out Benchmark *(Optional)*

```bash
.venv/bin/python -m src.spark_benchmark
```

### Sync Medallion Layers to AWS S3 *(Optional)*

```bash
aws s3 sync data/ s3://citi-bike-portfolio-data-lake/data/
```

## 13. Security and Governance

- Raw source CSVs and generated `data/` Parquet/CSV artefacts are excluded from Git via `.gitignore`.
- AWS credentials are stored locally via `aws configure` (`~/.aws/credentials`) and are never committed to the repository.
- Zero direct personal identifiers (PII) exist in the source datasets, and BI exports are restricted to aggregated daily, hourly, and station-level marts.
- All source anomalies and veracity limitations are documented transparently rather than silently modified.

See [docs/governance_pack.md](docs/governance_pack.md) for the dataset datasheets, equity/bias audit, and AI-assistance verification note.

## 14. Known Limitations

- **Sample Dataset:** `sample_citibike_2023.csv` is a 1,000,000-trip sample rather than the full ~35M annual NYC Citi Bike population; findings reflect relative shares and directional rankings rather than absolute citywide totals.
- **Precipitation Veracity Mismatch:** Cross-checking known 2023 NYC storm dates (the **2023-09-29 flash flood** where trips fell to `1,344` and **2023-09-23–24 Ophelia** at `957–969` trips) revealed `nyc_temperature.csv` records `0.00 in` / `0.03 in` on those dates; it reliably captures seasonal temperature trends (`33.2°F` Jan vs. `81.5°F` Jul) but should be replaced with live NOAA/Open-Meteo hourly precipitation before rain-dispatch use (documented in [docs/adrs/ADR-002.md](docs/adrs/ADR-002.md)).
- **Geographic Coverage Bias:** Citi Bike stations are concentrated in Manhattan, western Brooklyn, and western Queens; `imbalance_ratio_pct` is exposed alongside `net_flow` so outer-borough stations are not starved by volume-only rebalancing.
- **Single-Machine Spark Benchmark:** PySpark was executed in `local[*]` mode on one machine rather than a multi-node cloud cluster.
- **Local BI Import:** Google Looker Studio uses uploaded Gold BI CSVs rather than a live Athena/S3 query connection.

## 15. Documentation

- [Project Proposal & Risk Register](docs/project_proposal.md)
- [Bronze Data Profile](docs/data_profile.md)
- [Silver Data Quality & Quarantine Report](docs/data_quality_report.md)
- [Gold Star Schema & Analytical Findings](docs/gold_schema.md)
- [ADR-001: Engine & Storage Format Selection](docs/adrs/ADR-001.md)
- [ADR-002: Data Quality, Timezone, Trace Weather & Veracity Policy](docs/adrs/ADR-002.md)
- [Looker Studio 5-Page Dashboard Guide](docs/looker_studio_guide.md)
- [Ethics, Privacy & Data Governance Pack](docs/governance_pack.md)
- [Final Presentation Outline & Q&A Prep](docs/presentation_outline.md)

## 16. Author

Gnanasree Shivaji

MSc Computer Science — Big Data and Artificial Intelligence

SRH University, Leipzig, Germany

Module: Big Data and Business Intelligence
