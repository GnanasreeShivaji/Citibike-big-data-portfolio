# Final Presentation Outline — NYC Citi Bike 2023 Operations & Weather Analytics

**Target Length:** 10 minutes + 5 minutes Q&A  
**Checklist Alignment (Day 4 & Days 5–6):** Business answer, justified architecture & ADRs, data-quality & veracity evidence, Gold star schema / BI readiness, and honest lessons learned.

---

## Slide-by-Slide Plan (8 Slides)

### Slide 1 — Title & Business Question *(1.0 min)*
- **Headline:** *Optimizing NYC Citi Bike Rebalancing & E-Bike Allocation with a Medallion Lakehouse*
- **Business Question:** *"To help NYC Citi Bike Operations Managers optimize daily bike rebalancing and e-bike fleet allocation, we measure daily/hourly trip volume, net station flow imbalance, trip duration, and e-bike share by station, rider segment, and weather band across 2023 using 1M Citi Bike trips and 365 daily NYC weather observations."*
- **Heilmeier Hook:** Why raw CSV analysis fails (corrupt durations up to 281.6 hrs, split station IDs, missing weather context).

### Slide 2 — Data Sources & Pre-Commit Profiling *(1.0 min)*
- **Sources:** `sample_citibike_2023.csv` (`1,000,000` rows, `188.24 MB`) + `nyc_temperature.csv` (`365` days, `13 KB`).
- **Join Verification:** `100.00%` key coverage (`1,000,000 / 1,000,000`) after explicit `DD/MM/YY` parsing (confirmed via Jan `33.2°F` vs. Jul `81.5°F` seasonal sanity check).
- **Storage Win (Day 2):** Raw CSV → Bronze ZSTD Parquet cut size **4.33×** (`188.24 MB` → `43.45 MB`) in `1.10s`.

### Slide 3 — Architecture & ADR-001 (DuckDB vs. PySpark) *(1.5 min)*
- Show the **Medallion Architecture diagram** (`Bronze → Silver / Quarantine → Gold Star Schema & BI Marts`).
- **Engineering Judgement ("Choose tools by data size"):** Present live benchmark results from `src/spark_benchmark.py`:
  - **DuckDB `2.0.1`:** `1.01s` Silver + Gold (`2.26s` full end-to-end incl. writing all Parquet/CSV/docs).
  - **PySpark `4.3.0` (`local[*]`, OpenJDK 17):** `8.04s` (`2.35s` JVM startup + `5.69s` job) with verified `BroadcastHashJoin` and **100% exact parity** (`965,899` Silver, `34,101` Quarantine, `96,023` e-bikes).
  - **Cloud / NoSQL Scale-Out Path (Day 5–6):** Delta/Iceberg on S3/GCS for >50 GB multi-year history; Redis/Cassandra for live 60-second GBFS dock status decoupled via CDC.

### Slide 4 — Data Quality & Quarantine Evidence (ADR-002) *(1.5 min)*
- **100% Row Conservation:** `1,000,000` Bronze == **`965,899` Silver (96.59%)** + **`34,101` Quarantine (3.41%)**.
- **Top Rejection Drivers:** `duration_min_60s` (`30,437` false starts/re-docks incl. `31` negative & `364` zero-second glitches), `end_station_present` (`2,808`), `duration_max_6h` (`1,581` up to 281.6 hrs), `valid_coordinates` (`713`).
- **Spotlight Catch #1 — Float-Truncated Station IDs:** Show before/after for *Broadway & W 58 St* (`6948.1` vs. `6948.10` created fake `-878` / `+895` opposing flows across `91` stations / `43,045` endpoints). Normalizing trailing zeros unified `2,293` → `2,204` physical stations.
- **Automated Verification:** `pytest -v` enforces 8 contract checks in `0.14s`.

### Slide 5 — Gold Star Schema & Semantic Layer Design *(1.5 min)*
- Show the **Kimball Star Schema ER diagram**: `fact_trips` (Hive-partitioned by `year_month`, `965,899` rows) + `dim_date` (`365`), `dim_weather` (`365`), role-played `dim_station` (`2,204` for start & end), and `dim_rider_bike` (`5`).
- **BI Best Practice (Days 2 & 5–6):** All 4 Gold BI marts (`data/gold/bi_csv/` & `marts/`) expose **additive numerators and denominators** so Power BI / Looker Studio compute true `SUM / SUM` ratios—never `AVG(ratio)`.
- Global flow conservation verified: `SUM(departures) == SUM(arrivals) == 965,899`, `SUM(net_flow) == 0`.

### Slide 6 — Business Answer: Demand, Fleet Mix & Rebalancing Hotspots *(1.5 min)*
- **Temperature & Seasonal Demand:** Daily trips nearly double from **Freezing (`<32°F`: 1,767/day)** to **Hot (`>=80°F`: 3,298/day)** while casual share grows from `12.2%` to `22.5%`. E-bike share peaks in **winter (`16.6%`)**, confirming e-bikes as resilient cold-weather commuter assets.
- **Commute vs. Leisure Timing:** Weekdays peak sharply at **17:00–18:00** (members, median `8.5 min`); weekends peak **14:00–16:00** (`26.0%` casual, median `13.8 min`).
- **Actionable Rebalancing Corridors:** Restock chronic Midtown West deficit docks (*Broadway & W 56 St* `-357`, *Broadway & W 53 St* `-248`, *W 49 St & 8 Ave* `-235`) using surplus bikes cleared from transit/waterfront arrival hubs (*W 30 St & 10 Ave* `+284`, *8 Ave & W 33 St / Penn Station* `+195`, *Old Slip & South St* `+185`).

### Slide 7 — Veracity Audit, Ethics & Governance *(1.0 min)*
- **Spotlight Catch #2 — Known-Event Veracity Check:** Testing NYC's historic **2023-09-29 flash flood** (`1,344` trips) and **Sep 23–24 Tropical Storm Ophelia** (`957–969` trips) exposed that `nyc_temperature.csv` records `0.00 in` / `0.03 in` rain on those dates. Lesson: *100% join coverage does not guarantee source veracity!*
- **Privacy & Equity:** Zero direct PII; BI exports restricted to aggregated marts; equity safeguard using `imbalance_ratio_pct` alongside raw volume so outer-borough stations are not starved by volume-only optimization.

### Slide 8 — Lessons Learned & Next Steps *(1.0 min)*
- **Three Engineering Takeaways:**
  1. Always inspect Gold outputs with domain sanity checks (caught both the `.X0` station-ID split and the Sep 29 weather veracity mismatch).
  2. Watch SQL three-valued `NULL` logic when migrating filters to PySpark (`F.coalesce(is_valid, False)`).
  3. Match tools to data scale—DuckDB delivered `8.0×` faster local iteration while PySpark proved cluster readiness.
- **Next Production Steps:** Replace static weather CSV with live hourly NOAA/Open-Meteo API, connect `data/gold/bi_csv/` to Power BI / Looker Studio, and feed quarantined `< 60s` re-docks to a bike-maintenance alert stream.

---

## Anticipated Q&A (Grill-Ready Answers)

1. **Q: Why didn't you use Spark for everything in a Big Data course?**  
   *A:* Per Day 4's data-size guidance, our 188 MB dataset fits comfortably in RAM. DuckDB runs the entire Bronze→Gold pipeline in `2.26s`, **8.0× faster** than local PySpark (`8.04s`), while our `src/spark_benchmark.py` still proves Spark SQL portability, `BroadcastHashJoin`, and 100% result parity for scaling past 50 GB (ADR-001).
2. **Q: Why quarantine `< 60s` trips instead of keeping them?**  
   *A:* Trips under 60 seconds (`30,437` rows) are overwhelmingly instant re-docks/false starts that distort commute duration KPIs. Because we route them to `quarantine_trips.parquet` rather than deleting them, maintenance teams can still mine them for defective-bike patterns.
3. **Q: How did you catch the station-ID bug and the weather mismatch?**  
   *A:* By auditing the actual Gold outputs instead of trusting "tests passed": seeing *Broadway & W 58 St* appear as both #1 Deficit and #1 Surplus exposed float-truncated IDs (`6948.1` vs. `6948.10`), and seeing flat rain elasticity prompted a Day 4 *"test with a known event"* check against NYC's Sep 29, 2023 flood.
4. **Q: How do you prevent the "average of ratios" bug in BI dashboards?**  
   *A:* Every Gold mart stores additive numerators (`ebike_trips`, `member_trips`, `total_duration_sec`, `arrivals`, `departures`) and denominators (`trip_count`), so Power BI / Looker Studio calculate weighted KPIs via `SUM / SUM`.
