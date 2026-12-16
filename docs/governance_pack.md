# Ethics, Privacy & Data Governance Pack

**Project:** NYC Citi Bike 2023 Operations & Weather Analytics (`BST-CS4BD-08`)  
**Date:** 2026-12-16  
**Scope:** Dataset datasheets, privacy/re-identification assessment, bias analysis, data contract & lineage, and AI-assistance verification note.

---

## 1. Dataset Datasheets (Gebru et al. Framework)

### Source A — `sample_citibike_2023.csv`
- **Motivation & Provider:** Publicly released NYC Citi Bike trip histories published by Lyft / NYC Bike Share under the Citi Bike Data License Agreement, sampled to `1,000,000` trips across calendar year 2023 (`188.24 MB` CSV).
- **Composition:** One row per bike trip (`ride_id`, `rideable_type`, `started_at`, `ended_at`, start/end station ID, name, latitude, longitude, `member_casual`). Zero direct personal identifiers (no rider ID, name, email, payment method, age, or gender—Citi Bike removed demographic fields in 2021 for privacy).
- **Known Preprocessing & Cleaning:** Preserved raw as strings in Bronze (`all_varchar=true`); validated in Silver across 11 explicit rules (`965,899` passed / `96.59%`, `34,101` quarantined / `3.41%`); float-truncated 1-decimal station IDs (`91` IDs across `43,045` endpoints) normalized back to canonical `.X0` format.
- **Recommended & Out-of-Scope Uses:** Appropriate for relative demand patterns, commute-vs.-leisure curves, fleet mix ratios, and station rebalancing prioritization. **Not appropriate** for estimating absolute citywide revenue or total fleet volume without scaling for the sampling fraction (~1M sample vs. ~35M full 2023 trips).

### Source B — `nyc_temperature.csv`
- **Motivation & Provider:** Daily NYC meteorological summary (`365` rows, `13.0 KB` CSV) recording `tmax`, `tmin`, `tavg`, `departure`, `HDD`, `CDD`, `precipitation`, `new_snow`, and `snow_depth`.
- **Preprocessing & Cleaning:** UTF-8 BOM stripped cleanly; `DD/MM/YY` parsed explicitly to ISO `YYYY-MM-DD` (validated via seasonal test: Jan `33.2°F` vs. Jul `81.5°F`); NOAA `"T"` trace codes preserved via boolean audit flags (`is_precip_trace`, `is_new_snow_trace`, `is_snow_depth_trace`) and mapped to `0.005` inches.
- **Critical Veracity Limitation (Known-Event Audit):** Cross-checking against NYC's historic **2023-09-29 flash flood** (trips fell to `1,344`) and **2023-09-23–24 Tropical Storm Ophelia** (`957–969` trips) revealed `nyc_temperature.csv` logs `0.00 in` / `0.03 in` on those dates. **Governance rule:** Use this file for **seasonal temperature elasticity**, and require replacement with live verified 2023 NOAA/Open-Meteo hourly precipitation before operational rain-dispatch decisions.

---

## 2. Privacy & Re-Identification Risk Assessment

| Risk Area | Assessment | Concrete Mitigation in This Pipeline |
| :--- | :--- | :--- |
| **Direct PII** | **None present** in either raw CSV (`ride_id` is an opaque trip hash, not a user account ID). | No PII columns collected or persisted; Bronze retains only source fields + ingestion audit metadata. |
| **Spatiotemporal Re-Identification** | **Low–Medium** at raw trip grain: combining exact second-level `started_at`/`ended_at` with specific start/end dock coordinates on low-traffic late-night stations could theoretically link an individual's commute if joined with external data (e.g., social media check-ins). | All BI-facing exports (`data/gold/bi_csv/` and `data/gold/marts/`) are **strictly aggregated** to daily, monthly-station, or hourly-weather buckets—never exposing individual trip timestamps to dashboards. |
| **Raw Data Exposure** | Large raw CSVs and local Parquet layers should not be accidentally pushed to public Git repositories. | `.gitignore` excludes `*.csv`, `*.zip`, and generated `data/` artifacts while keeping code, tests, ADRs, and Markdown reports reproducible. |

---

## 3. Bias & Equity Audit (Day 1 Taxonomy)

1. **Geographic & Socioeconomic Coverage Bias (Network Selection Bias):**
   - Citi Bike's dock density is heavily concentrated in Manhattan, western Brooklyn, and western Queens, with far sparser coverage in the Bronx, eastern Brooklyn, and zero coverage in Staten Island.
   - *Operational risk:* Optimizing rebalancing vans purely by absolute `abs_net_flow` concentrates resources in high-volume Midtown/Downtown corridors and can systematically starve lower-volume, outer-borough equity stations.
   - *Mitigation:* `gold_station_rebalancing_annual` exposes **both** `net_flow` (volume) and `imbalance_ratio_pct` (normalized pressure), allowing operations managers to set minimum service-level floors for outer-borough docks.
2. **Sampling Bias (`1M` Trip Sample):**
   - `sample_citibike_2023.csv` represents a ~2.8% sample of 2023 NYC Citi Bike activity. Rare stations or extreme weather-hour cells have higher variance; all KPI documentation frames findings in **shares, ratios, and directional rankings** rather than absolute citywide totals.
3. **Exclusion / Survivorship Bias from Quarantine Rules:**
   - Quarantining `30,437` trips `< 60s` cleans false starts from commuter duration KPIs, but those short re-docks also carry a valuable operational signal (riders unlocking a bike with a flat tire or dead e-bike battery and immediately re-docking it).
   - *Mitigation:* Quarantined rows are **never deleted**—they remain preserved in `data/quarantine/quarantine_trips.parquet` tagged with `failed_rules` so maintenance teams can analyze high-defect docks separately.
4. **Spatial Weather Aggregation Bias:**
   - A single daily Central Park reading masks intra-day rainstorms (e.g., 17:00 rush-hour downpour vs. 03:00 rain) and microclimate differences across five boroughs. Moving to hourly station-matched weather is recommended for Phase 2.

---

## 4. Data Governance, Lineage & Automated Data Contract

- **Immutability & Lineage:** Raw CSVs are never edited in place. Bronze stores untouched strings (`all_varchar=true`) stamped with `_bronze_row_id`, `_ingested_at`, and `_source_file`, providing full row-level traceability into Silver and Quarantine.
- **Automated Data Contract (`tests/test_pipeline.py`):** Every pipeline run is verified against 8 automated `pytest` assertions:
  1. Bronze row counts (`1,000,000` trips, `365` weather days) and audit metadata present.
  2. Exact row conservation: `Bronze == Silver + Quarantine` (`1,000,000 == 965,899 + 34,101`).
  3. Zero duplicate `ride_id`, duration strictly within `[60s, 21,600s]`, zero out-of-bounds NYC coordinates, zero float-truncated 1-decimal station IDs, 12 monthly Hive partitions.
  4. Zero untagged Quarantine rows (`LEN(failed_rules) >= 1`).
  5. Complete 365-day weather spine with zero `tmin > tavg > tmax` violations and July > January seasonal sanity check.
  6. 100% Gold Star Schema referential integrity (`fact_trips == silver_trips`), global station flow conservation (`SUM(departures) == SUM(arrivals)`, `SUM(net_flow) == 0`), and Parquet-vs.-CSV mart parity.
- **Access & Lifecycle Policy (Production Blueprint):** In a cloud lakehouse, Bronze and Quarantine would reside in restricted data-engineering buckets (90-day raw retention / lifecycle archival to cold storage), while BI tools receive read-only access strictly to Gold marts.

---

## 5. AI Assistance & Verification Note (Day 4 Portfolio Requirement)

- **What AI assistance was used for:** Structuring the Medallion Python modules (`src/bronze.py`, `src/silver.py`, `src/gold.py`, `src/spark_benchmark.py`, `run_pipeline.py`), drafting `pytest` assertions, and organizing documentation (proposal, ADRs, governance pack, presentation outline) aligned with the `BST-CS4BD-08` lecture syllabus.
- **How every output was independently verified:**
  1. **Live Execution & Automated Tests:** Every layer was executed locally from raw CSVs (`run_pipeline.py`, `2.26s`) and validated via `.venv/bin/pytest -v` (**8/8 passed in `0.14s`**).
  2. **Cross-Engine Parity Verification:** The Silver validation logic and Gold daily weather aggregation were independently re-implemented in **PySpark `4.3.0`** (`src/spark_benchmark.py`) and verified to match DuckDB to the exact row (`Silver = 965,899`, `Quarantine = 34,101`, `Days = 365`, `E-bikes = 96,023`).
  3. **Manual Inspection of Analytical Outputs:** Reviewing actual Gold tables caught two critical real-world issues that code alone would not flag—the upstream `6948.1` vs. `6948.10` station-ID float-truncation bug (fixed in Silver) and the Sep 29, 2023 flood precipitation veracity mismatch in `nyc_temperature.csv` (documented transparently rather than hidden).
