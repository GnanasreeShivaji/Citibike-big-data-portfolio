# Project Proposal — NYC Citi Bike 2023 Operations & Weather Analytics

**Course:** Big Data & Business Intelligence (`BST-CS4BD-08`)  
**Scope:** Full-year 2023 NYC Citi Bike trips (1,000,000-row sample) integrated with daily NYC Central Park weather observations (365 days)  
**Architecture:** Medallion Lakehouse (`Bronze → Silver / Quarantine → Gold Star Schema & KPI Marts`) built with **DuckDB + Parquet** as primary engine and a **PySpark** scale-out comparison job.

---

## 1. Business Question

> **"To help NYC Citi Bike Operations Managers optimize daily bike rebalancing and e-bike fleet allocation, we measure daily and hourly trip volume, net station flow imbalance, median trip duration, and e-bike trip share by station, rider type (`member` vs. `casual`), and weather band across Jan–Dec 2023, using Citi Bike 2023 trip records and NYC daily weather observations."**

### Heilmeier Catechism (7-Point Check)

1. **What are you trying to do?** Build a clean, auditable analytics pipeline and star-schema data mart that quantifies how calendar patterns and weather conditions drive Citi Bike demand and station-level bike shortages/surpluses across NYC.
2. **How is it done today, and what are the limits?** Analyzing raw trip CSVs directly mixes corrupt trips (negative durations, missing stations, false starts) into KPIs, requires slow repeated scans, and omits weather context needed to separate routine weekday commuting from weather-driven demand drops.
3. **What is new in our approach, and why will it work?** We separate immutable raw ingestion (Bronze), rule-based validation with explicit Quarantine tracking (Silver), and an additive Star Schema + pre-aggregated BI marts (Gold), backed by automated `pytest` reconciliation checks and a DuckDB-vs.-PySpark benchmark.
4. **Who cares? If you succeed, what difference does it make?** Citi Bike operations and rebalancing planners gain reliable, BI-ready metrics showing *which* stations systematically accumulate surpluses vs. deficits, *when* peak commuter pressure occurs, and *how sharply* rain/temperature shifts demand between classic and e-bikes.
5. **What are the risks?** Date-format and trace-weather (`"T"`) parsing mismatches, outlier durations distorting averages, missing station IDs on ~0.3% of trips, and misleading "average-of-ratios" KPIs in BI tools.
6. **How much will it cost (time & compute), and how long will it take?** Zero cloud cost—runs locally on a single laptop in seconds with DuckDB (and minutes in local PySpark) using ~200 MB of source data, structured across 6 disciplined engineering milestones.
7. **What are the midterm and final "exams" to check for success?** End-to-end single-command pipeline execution with 100% row reconciliation (`Bronze == Silver + Quarantine`), passing `pytest` data-quality suite, documented Gold star schema + BI-ready CSV/Parquet exports, ADRs, and a governance pack.

---

## 2. KPI Tree & KPI Definitions

### KPI Hierarchy
- **North Star Operational Outcome:** *Station Availability & Fleet Utilization Efficiency*
  - **Demand Volume:** Total Valid Trips (`daily`, `hourly`, `monthly`)
  - **Rebalancing Pressure:** Net Station Flow (`Arrivals - Departures`) & Imbalance Ratio (`|Arrivals - Departures| / (Arrivals + Departures)`)
  - **Fleet Mix:** E-Bike Trip Share (`SUM(is_ebike) / SUM(trip_count)`)
  - **Usage Profile:** Rider Segment Mix (`Member Share`) & Median / Mean Trip Duration (`SUM(duration_sec) / SUM(trip_count)`)
  - **Weather Elasticity:** Trip Volume Change vs. Mild Dry Baseline (`tavg` 60–75°F, `precipitation = 0`)

### KPI Cards (Semantic Layer Contract)

| KPI | Formula (Additive / Safe) | Grain | Owner | Comparison / Benchmark |
| :--- | :--- | :--- | :--- | :--- |
| **Daily Trip Volume** | `COUNT(ride_id)` (in Gold: `SUM(trip_count)`) | Day / Month / Weather Band | Operations Manager | Weekday vs. Weekend; Rainy vs. Dry baseline; Month-over-Month |
| **Net Station Flow** | `SUM(arrivals) - SUM(departures)` | Station × Day / Hour | Rebalancing Lead | Balanced target = `0`; flag top 10 chronic deficit (`< 0`) & surplus (`> 0`) stations |
| **E-Bike Share (%)** | `100.0 * SUM(ebike_trips) / SUM(trip_count)` *(never `AVG(ratio)`)* | Day / Station / Rider Type | Fleet Manager | Overall 2023 average (~10.1%) & Member vs. Casual split |
| **Mean & Median Trip Duration (min)** | Mean: `SUM(total_duration_sec) / SUM(trip_count) / 60`; Median computed on Silver/Fact | Rider Type / Bike Type / Weather Band | Operations Analyst | Classic vs. E-bike; Member commute vs. Casual leisure |
| **Data Quality Pass Rate (%)** | `100.0 * silver_rows / bronze_rows` | Pipeline Run | Data Engineer | Target `>= 95%`; every quarantined row tagged with rule(s) |

---

## 3. Data Source Assessment (Pre-Profiled)

Both sources are already downloaded locally and profiled before committing to architecture:

| Field | Source A: Citi Bike Trips | Source B: NYC Daily Weather |
| :--- | :--- | :--- |
| **File** | `sample_citibike_2023.csv` | `nyc_temperature.csv` |
| **Owner / Provider** | Lyft / NYC Citi Bike System Data | NOAA / NYC Central Park Daily Climate Summary |
| **Licence / Terms** | Citi Bike Data License Agreement (public open trip data) | Public domain meteorological data |
| **Format & Access** | Local CSV (UTF-8), 197.4 MB | Local CSV (UTF-8 with BOM `\ufeff`, CRLF), 13.3 KB |
| **Volume** | 1,000,000 rows × 14 columns (incl. unnamed index) | 365 rows × 10 columns |
| **Time Coverage** | `2023-01-01 00:08:41` to `2023-12-31 23:59:22` (365 days) | `2023-01-01` to `2023-12-31` (365 days) |
| **Grain & Primary Key** | 1 row = 1 bike trip; PK: `ride_id` (100% unique: 1,000,000/1,000,000) | 1 row = 1 calendar day in NYC; PK: `weather_date` |
| **Known Quality Issues** | Unnamed leading index col; `31` negative durations; `364` zero durations; `30,042` trips `< 60s`; `1,581` trips `> 6h` (`713 > 24h`); `541` null start stations; `2,808` null end stations; `713` null end lat/lng | UTF-8 BOM on header; `DD/MM/YY` date strings; non-numeric `"T"` (Trace) in `precipitation` (`52` days), `new_snow` (`13` days), `snow_depth` (`10` days) |
| **Join Plan & Coverage** | `CAST(started_at AS DATE)` ⋈ `weather_date` (parsed from `DD/MM/YY`) — **Verified Key Coverage: 1,000,000 / 1,000,000 (100.00%)** | Joined cleanly at daily grain via `dim_date` / `dim_weather` |

---

## 4. Planned Architecture

Per Day 4's *"Choose tools by data size"* principle, ~200 MB of data is best processed locally with **DuckDB + Parquet** for sub-second iteration, while a parallel **PySpark** comparison job demonstrates distributed-processing mechanics (Day 3) and backs **ADR-001** with measured runtime benchmarks.

```mermaid
flowchart LR
    subgraph Sources["Raw Sources (Local CSV)"]
        S1["sample_citibike_2023.csv<br/>(1M trips, 197 MB)"]
        S2["nyc_temperature.csv<br/>(365 days, 13 KB)"]
    end

    subgraph Bronze["Bronze Layer (Immutable Parquet)"]
        B1["bronze_citibike_trips<br/>+ _ingested_at, _source_file"]
        B2["bronze_nyc_weather<br/>+ _ingested_at, _source_file"]
    end

    subgraph SilverQ["Silver & Quarantine (Validated)"]
        SV1["silver_trips<br/>(partitioned by year_month)"]
        SV2["silver_weather<br/>(ISO date, trace flags)"]
        Q1["quarantine_trips<br/>(+ failed_rules[])"]
        DQR["docs/data_quality_report.md"]
    end

    subgraph Gold["Gold Layer (Star Schema + BI Marts)"]
        G1["Star Schema:<br/>fact_trips + dim_date, dim_weather,<br/>dim_station, dim_rider_bike"]
        G2["BI Marts (Parquet + CSV):<br/>gold_daily_kpis<br/>gold_station_rebalancing<br/>gold_hourly_weather_patterns"]
    end

    subgraph Verify["Verification & Scale-Out"]
        T1["pytest Data Quality Suite"]
        SP["PySpark Benchmark Job<br/>(ADR-001 evidence)"]
    end

    S1 --> B1
    S2 --> B2
    B1 --> SV1
    B1 --> Q1
    B2 --> SV2
    SV1 --> DQR
    Q1 --> DQR
    SV1 --> G1
    SV2 --> G1
    G1 --> G2
    G1 --> T1
    B1 -. "Scale-out comparison" .-> SP
```

---

## 5. Premortem & Risk Register

*Premortem prompt: "It is presentation day and our portfolio project failed or lost credibility. Why?"*

| # | Category | Risk | Likelihood | Impact | Early Warning | Mitigation | Owner |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **R1** | Data Quality | `DD/MM/YY` weather dates misparsed as `MM/DD/YY` (swapping day/month on days 1–12) | High | High | Unexpected warm temperatures in January or missing join dates | Enforce explicit `strptime(date, '%d/%m/%y')` and assert all 365 dates of 2023 + seasonal sanity test (July `tavg` > Jan `tavg`) | Data Engineer |
| **R2** | Data Quality | `"T"` (Trace) strings in `precipitation`/`new_snow`/`snow_depth` break numeric casts or silently drop rows | High | Medium | Cast exceptions or unexpected nulls on 52+ days | Preserve explicit boolean flags (`is_precip_trace`, etc.) and map `"T"` → `0.005` inches (documented in ADR-002) | Data Engineer |
| **R3** | Data Quality | Extreme trip durations (`< 0s`, `0s`, `< 60s` false starts, or `> 6h` unreturned bikes) distort mean duration & KPIs | High | High | Negative min duration or inflated average duration | Quarantine invalid durations (`< 60s` or `> 6h`) with explicit `failed_rules` and report exact counts in `data_quality_report.md` | Data Engineer |
| **R4** | Analytical / BI | Downstream BI tools compute "average of ratios" (`AVG(ebike_share)`) instead of weighted `SUM/SUM` | Medium | High | Roll-up KPI doesn't match raw totals | Store additive numerators (`ebike_trips`, `total_duration_sec`) and denominators (`trip_count`) in Gold marts | Analytics Engineer |
| **R5** | Technical | PySpark fails locally due to missing Java Runtime (JDK 17/21) or high JVM startup overhead | High | Medium | `java -version` returns no JDK installed | Keep DuckDB as primary production engine; install OpenJDK 17 (or run PySpark cleanly once JDK is present) and document trade-off in ADR-001 | Data Engineer |
| **R6** | Analytical / Scope | Citi Bike sample (`1M` rows vs. ~35M annual trips) misinterpreted as absolute NYC total ridership | Medium | High | Stakeholder treats sample counts as full fleet volume | State clearly in proposal, Gold docs, and Governance Pack that `sample_citibike_2023.csv` is a 1M-trip sample; emphasize relative shares, net-flow patterns, and normalized ratios | Project Lead |
| **R7** | Ethics / Privacy | Station coordinates + exact start/end timestamps could theoretically risk trip re-identification on low-volume stations | Low | Medium | Granular trip-level exports shared externally | Restrict BI marts to aggregated daily/hourly station counts; document location-privacy and geographic coverage bias in Governance Pack | Project Lead |

---

## 6. MoSCoW Scope & 6-Step Execution Plan

- **Must Have:** Reproducible Bronze → Silver/Quarantine → Gold pipeline (`run_pipeline.py`), automated Data Quality Report, documented Star Schema + additive BI-ready KPI marts (Parquet + CSV), `pytest` suite, ADRs, Governance Pack.
- **Should Have:** PySpark scale-out comparison job benchmarked against DuckDB (ADR-001 evidence), clean README with Mermaid diagrams, Final Presentation outline.
- **Won't Have (Explicitly Out of Scope):** Custom Streamlit web app (Gold tables exported ready for external BI tool such as Power BI / Looker Studio) and ML forecasting model.

| Step | Milestone | Key Outputs |
| :--- | :--- | :--- |
| **Step 1** | Project Setup & Proposal | Repo layout, `uv` env (`pyproject.toml`), `docs/project_proposal.md` |
| **Step 2** | Bronze Layer & Profiling | `src/bronze.py`, Bronze Parquet files, `docs/data_profile.md` |
| **Step 3** | Silver, Quarantine & DQ Report | `src/silver.py`, partitioned Silver + Quarantine Parquet, `docs/data_quality_report.md` |
| **Step 4** | Gold Star Schema & KPI Marts | `src/gold.py`, Star Schema tables + BI-ready Parquet/CSV marts, `docs/gold_schema.md` |
| **Step 5** | Orchestration, Tests, PySpark & ADRs | `run_pipeline.py`, `tests/test_pipeline.py`, `src/spark_benchmark.py`, `docs/adrs/ADR-001.md` & `ADR-002.md` |
| **Step 6** | Governance, README & Presentation | `docs/governance_pack.md`, `README.md`, `docs/presentation_outline.md` |
