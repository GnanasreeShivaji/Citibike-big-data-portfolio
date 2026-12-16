# Looker Studio (Google Data Studio) — 5-Page Dark-Theme Dashboard Blueprint

This guide translates our verified **Gold BI CSV exports** (`data/gold/bi_csv/`) into a sleek, 5-page **dark-theme executive Looker Studio dashboard** modeled on the clean multi-tab layout of your reference screenshots (*Executive → Commute & Fleet → Station Rebalancing → Weather & Seasonality → Data Quality & Trust*), while passing all 8 items of the course's **Day 5–6 Dashboard Review Checklist**.

---

## 1. Visual Theme Setup (Matches Reference Dark-Mode Layout)

In Looker Studio: **Theme and layout → Customize**:
- **Canvas Size:** `16:9` (`1280 × 720` or `1440 × 810` for clean breathing room)
- **Page Background:** `#1E1E1E` (deep charcoal)
- **Chart / Card Background:** `#252526` with `1px solid #3C3C3C` border (subtle crisp card framing like your screenshots)
- **Primary Text:** `#FFFFFF` | **Secondary / Axis Text:** `#B8B8B8` | **Gridlines:** `#333333` (dashed)
- **Chart Color Palette (accessible on dark canvas):**
  1. Primary Accent (Trips / Main Series): `#7FB3F5` (soft sky blue)
  2. Secondary Accent (Weekend / Casual / E-bike): `#F4B400` (warm amber)
  3. Deficit / Alert Accent: `#EA6A47` (coral red)
  4. Surplus / Positive Accent: `#48B8A0` (mint teal)
  5. Muted Neutral: `#8E9AAF`
- **Navigation Style:** **Theme and layout → Layout → Navigation type → Left** or **Tab** (bottom/top tabs matching *Executive | Commute & Fleet | Rebalancing | Weather | Data Quality*).

---

## 2. Upload Your Gold CSVs (Zero Blending Needed!)

Go to [lookerstudio.google.com](https://lookerstudio.google.com) → **Create → Report → File Upload** (or upload each CSV to Google Sheets first if you prefer auto-refresh) and add these **6 Gold CSVs** from `data/gold/bi_csv/`:

| CSV File | Rows | Used On | Special Field Type to Check After Upload |
| :--- | ---: | :--- | :--- |
| `gold_daily_kpis.csv` | 365 | Pages 1 & 4 | `full_date` → Date (`YYYYMMDD`); `year_month` → Text |
| `gold_hourly_weather_patterns.csv` | 1,773 | Pages 2 & 4 | `start_hour` → Number (Dimension) |
| `gold_rider_bike_summary.csv` | 112 | Page 2 | `trip_count`, `ebike_trips`, `total_duration_sec` → Number |
| `gold_station_rebalancing_annual.csv` | 2,204 | Page 3 | **`lat_lng` → Geo → Latitude, Longitude** *(enables Google Maps!)* |
| `gold_station_rebalancing_monthly.csv` | 22,738 | Page 3 (optional month drill) | `lat_lng` → Geo → Latitude, Longitude |
| `gold_dq_rule_summary.csv` & `gold_dq_monthly_pass_rate.csv` | 11 & 12 | Page 5 | `failed_rows`, `bronze_rows`, `silver_rows`, `quarantine_rows` → Number |

---

## 3. Mandatory Calculated Fields (Additive `SUM / SUM` — Never `AVG` of Ratios!)

In Looker Studio, click **Resource → Manage added data sources → Edit → Add a field** on `gold_daily_kpis` (and `gold_rider_bike_summary` / `gold_hourly_weather_patterns`):

| Field Name | Formula (Copy-Paste into Looker Studio) | Format |
| :--- | :--- | :--- |
| **E-Bike Share %** | `SUM(ebike_trips) / SUM(trip_count)` | Percent (`0.0%`) |
| **Member Share %** | `SUM(member_trips) / SUM(trip_count)` | Percent (`0.0%`) |
| **Casual Share %** | `SUM(casual_trips) / SUM(trip_count)` | Percent (`0.0%`) |
| **Weighted Mean Duration (min)** | `SUM(total_duration_sec) / (SUM(trip_count) * 60)` | Number (`0.0`) |
| **Avg Daily Trips** *(on `gold_daily_kpis`)* | `SUM(trip_count) / COUNT_DISTINCT(full_date)` | Number (`#,##0`) |
| **Station Imbalance %** *(on `gold_station_rebalancing_*`)* | `(SUM(arrivals) - SUM(departures)) / (SUM(arrivals) + SUM(departures))` | Percent (`0.0%`) |
| **Monthly DQ Pass Rate %** *(on `gold_dq_monthly_pass_rate`)* | `SUM(silver_rows) / SUM(bronze_rows)` | Percent (`0.00%`) |

---

## 4. 5-Page Layout Wireframes & Exact Visual Specs

---

### Page 1: `Executive` — Network Demand & Seasonality Overview
*Data source: `gold_daily_kpis.csv` (mirrors your Reference Screenshot 1 layout)*

- **Header (Top Center):** `NYC Citi Bike 2023 Operations Overview` / Subtitle: *Validated 1M-trip sample (`965,899` valid trips) · Gold Layer*
- **Row 1 — Top KPI Scorecard Strip (4–5 compact cards, no clutter):**
  1. **Valid Trips:** `SUM(trip_count)` → `965,899`
  2. **Avg Daily Trips:** `Avg Daily Trips` → `2,646`
  3. **E-Bike Share:** `E-Bike Share %` → `9.9%`
  4. **Member Share:** `Member Share %` → `81.2%`
  5. **Mean Duration (min):** `Weighted Mean Duration (min)` → `13.3`
- **Row 2 — Wide Main Chart (Full Width):**
  - **Combo Chart** (*"Monthly Trip Volume Tracks NYC Temperature Across 2023"*):
    - Dimension: `year_month` (sorted ascending)
    - Metric 1 (Bars, Left Axis, `#7FB3F5`): `SUM(trip_count)`
    - Metric 2 (Line, Right Axis, `#F4B400`): `AVG(tavg_f)`
- **Row 3 — Summary Table (Full Width, matching your Screenshot 1 middle table):**
  - **Table** (*"Seasonal Demand & Fleet Mix Summary"*):
    - Dimension: `season`
    - Metrics: `SUM(trip_count)`, `Avg Daily Trips`, `E-Bike Share %`, `Member Share %`, `Weighted Mean Duration (min)` (enable **Show summary row**!)
- **Row 4 — Left Filters + Right Grouped Bar Chart (exact Screenshot 1 bottom split!):**
  - **Left Column (20% width):** Two **Fixed-size List** filter controls (`season`, `day_type`) styled with dark checkboxes.
  - **Right Column (80% width):** **Grouped Column Chart** (*"Member vs. Casual Trips by Season"*):
    - Dimension: `season`
    - Metrics: `SUM(member_trips)` (`#7FB3F5`), `SUM(casual_trips)` (`#F4B400`)

---

### Page 2: `Commute & Fleet` — Hourly Demand & Rider Segment Mix
*Data sources: `gold_hourly_weather_patterns.csv` + `gold_rider_bike_summary.csv` (mirrors your Reference Screenshot 3 "Process" layout)*

- **Header:** `Commute vs. Leisure | Hourly Curves & Fleet Mix`
- **Row 1 — Full-Width Hourly Demand Chart:**
  - **Smoothed Line / Bar Chart** (*"Weekday 17:00 Commute Peak vs. Weekend 14:00 Leisure Peak"*, source: `gold_hourly_weather_patterns.csv`):
    - Dimension: `start_hour` (`0` to `23`, sorted ascending)
    - Breakdown Dimension: `day_type` (`Weekday` `#7FB3F5`, `Weekend` `#F4B400`)
    - Metric: `SUM(trip_count)` (or `AVG(avg_trips_per_day_hour)` normalized per day)
- **Row 2 — Horizontal Comparison Bar Chart (middle band like Screenshot 3):**
  - **Horizontal Bar Chart** (*"Weighted Mean Duration (min) & E-Bike Share by Rider Segment"*, source: `gold_rider_bike_summary.csv`):
    - Dimension: `member_casual`
    - Metric: `Weighted Mean Duration (min)` (Casual `20.0 min` vs. Member `11.7 min`) with direct data labels ON
- **Row 3 — Left Filters + Right Split Visuals (bottom band like Screenshot 3):**
  - **Left Column (20% width):** Fixed-size list filters (`season`, `day_type`, from `gold_rider_bike_summary.csv`).
  - **Middle-Right (40% width):** **Donut Chart** (*"Rider Segment Mix"* — Dimension: `member_casual`, Metric: `SUM(trip_count)` → 81.2% Member / 18.8% Casual).
  - **Far-Right (40% width):** **Horizontal Bar / Donut Chart** (*"Fleet Mix by Bike Type"* — Dimension: `rideable_type`, Metric: `SUM(trip_count)` → 89.9% Classic / 9.9% E-bike / 0.2% Docked).

---

### Page 3: `Rebalancing` — Station Surplus & Deficit Hotspots
*Data source: `gold_station_rebalancing_annual.csv` (mirrors your Reference Screenshot 2 "Leakage deep dive" layout — answers the core operational decision!)*

- **Header:** `Station Rebalancing Deep Dive | Chronic Deficit vs. Surplus Corridors`
- **Row 1 — 4 KPI Scorecard Boxes (bordered cards like Screenshot 2):**
  1. **Active Stations:** `COUNT_DISTINCT(station_id)` → `2,204`
  2. **Chronic Deficit Stations (`net_flow <= -50`):** Scorecard filtered to `rebalancing_status = "Chronic Deficit (Restock Bikes)"`
  3. **Chronic Surplus Stations (`net_flow >= 50`):** Scorecard filtered to `rebalancing_status = "Chronic Surplus (Remove Bikes)"`
  4. **Global Net Flow Check:** `SUM(net_flow)` → `0` *(proves flow conservation!)*
- **Row 2 — Two Side-by-Side Horizontal Bar Charts (Top 10 Action Lists):**
  - **Left Chart** (*"Top 10 Deficit Stations — Priority Restocking"*, `#EA6A47`):
    - Dimension: `station_name` | Metric: `SUM(net_flow)` | Sort: **Ascending** (`Broadway & W 56 St: -357` at top) | Bars: `10`
  - **Right Chart** (*"Top 10 Surplus Stations — Priority Dock Clearing"*, `#48B8A0`):
    - Dimension: `station_name` | Metric: `SUM(net_flow)` | Sort: **Descending** (`W 30 St & 10 Ave: +284` at top) | Bars: `10`
- **Row 3 — Left Filter + Interactive NYC Map + Action Table:**
  - **Left Column (18% width):** Filter control on `rebalancing_status` + Search box filter on `station_name`.
  - **Center (42% width):** **Google Maps → Bubble Map** (*"NYC Station Imbalance Map"*):
    - Location: `lat_lng`
    - Size: `SUM(abs_net_flow)`
    - Color dimension: `rebalancing_status` (Deficit = `#EA6A47`, Surplus = `#48B8A0`, Balanced = `#6C757D`)
    - Map Style: **Dark**
  - **Right (40% width):** **Sortable Table** (*"Station Rebalancing Action List"*):
    - Columns: `station_name`, `departures`, `arrivals`, `net_flow`, `Station Imbalance %`, `rebalancing_status`.

---

### Page 4: `Weather & Season` — Temperature Elasticity & Veracity Caveat
*Data source: `gold_daily_kpis.csv` (mirrors your Reference Screenshot 4 "Segment and region" matrix + grouped column + table layout)*

- **Header:** `Weather & Seasonal Elasticity | Temperature Bands & Day Type`
- **Row 1 — Cross-Tab Pivot Table (matching Screenshot 4 top matrix!):**
  - **Pivot Table** (*"Avg Daily Trips | Temperature Band × Day Type"*):
    - Row Dimension: `temp_band` (`Freezing (<32°F)` → `Hot (>=80°F)`)
    - Column Dimension: `day_type` (`Weekday`, `Weekend`)
    - Metric: `Avg Daily Trips` (plus optional `E-Bike Share %`) with Row & Column Totals ON
- **Row 2 — Wide Grouped Column Chart (matching Screenshot 4 middle chart!):**
  - **Grouped Column Chart** (*"Ridership & E-Bike Shift Across Temperature Bands"*):
    - Dimension: `temp_band`
    - Breakdown Dimension: `day_type` (`Weekday` `#7FB3F5`, `Weekend` `#F4B400`)
    - Metric: `Avg Daily Trips`
- **Row 3 — Bottom Split: Daily Extremes Table + Source Veracity Callout Box:**
  - **Left (65% width) Table** (*"Top & Lowest Ridership Days with Weather Context"*):
    - Columns: `full_date`, `day_name`, `tavg_f`, `precipitation_in`, `trip_count`, `E-Bike Share %`, `Casual Share %`
  - **Right (35% width) Dark Bordered Text Box** (*"Source Veracity Note — Known-Event Audit"*):
    - > *"Temperature reliably explains 2023 demand (`1,767` trips/day Freezing → `3,298` Hot; e-bike share peaks at `16.6%` in winter). Known-event verification against NYC's **2023-09-29 flash flood** (`1,344` trips) and **Sep 23–24 Ophelia** (`957` trips) revealed `nyc_temperature.csv` records `0.00 in` rain on those dates—so daily precipitation is intentionally excluded from operational rain-dispatch visuals (see ADR-002)."*

---

### Page 5: `Data Quality` — Pipeline Trust, Quarantine & Lineage
*Data sources: `gold_dq_rule_summary.csv` & `gold_dq_monthly_pass_rate.csv` (passes Day 5–6's "Trust: Freshness, quality checks & definitions visible" criterion!)*

- **Header:** `Data Quality & Governance | Bronze → Silver → Gold Reconciliation`
- **Row 1 — 4 KPI Scorecard Cards (source: `gold_dq_monthly_pass_rate.csv`):**
  1. **Bronze Rows In:** `SUM(bronze_rows)` → `1,000,000`
  2. **Silver Passed:** `SUM(silver_rows)` → `965,899`
  3. **Rows Quarantined:** `SUM(quarantine_rows)` → `34,101`
  4. **Overall Pass Rate:** `Monthly DQ Pass Rate %` → `96.59%`
- **Row 2 — Horizontal Bar Chart (mirrors Screenshot 1/2's clean horizontal ranked bar!):**
  - **Horizontal Bar Chart** (*"Quarantined Rows by Validation Rule"*, source: `gold_dq_rule_summary.csv`, `#EA6A47`):
    - Dimension: `rule` (`duration_min_60s` at top with `30,437`, followed by `end_station_present` `2,808`, `duration_max_6h` `1,581`, `valid_coordinates` `713`, `start_station_present` `541`, `dropoff_after_pickup` `395`)
    - Metric: `SUM(failed_rows)`
- **Row 3 — Bottom Split: Monthly Pass Rate Stability + Trust Footer Box:**
  - **Left (65% width) Line / Column Chart** (*"Monthly Pass Rate Stability (96.09%–97.08%)"*, source: `gold_dq_monthly_pass_rate.csv`):
    - Dimension: `year_month`
    - Metric: `Monthly DQ Pass Rate %` (set Y-axis min to `90%`, max to `100%` — clearly labeled on axis so the narrow stable band is readable without misleading truncation, or `0%–100%` for strict baseline honesty!)
  - **Right (35% width) Trust & Lineage Card (Text Box):**
    - Source: Citi Bike 2023 (`1M` sample) + NYC Weather (`365` days)
    - Engine: DuckDB `2.0.1` (`2.12s` end-to-end) · PySpark `4.3.0` (`100%` parity verified)
    - Automated Contract: `8/8 pytest` checks PASS · Station IDs normalized (`2,293` → `2,204`)
    - Semantic Rule: All ratios computed as weighted `SUM / SUM` from Gold marts

---

## 5. Pre-Submission Check (Day 5–6 8-Point Dashboard Review Checklist)

Before exporting screenshots or sharing your Looker Studio link, verify all 8 points:
1. **Purpose:** Can a stranger immediately tell it supports Citi Bike rebalancing & e-bike fleet planning? *(Page titles + subtitles make the decision explicit.)*
2. **KPIs:** Defined, compared (weekday vs. weekend, freezing vs. hot, target `net_flow = 0`), and computed via `SUM / SUM`?
3. **Chart choice:** Line/combo for time trends, horizontal bars for ranked station/rule names, map for NYC geography, pivot table for 2D matrix?
4. **Perception (5-second test):** Top KPI row + single hero chart stand out first on every page; max 3–5 visuals per page.
5. **Honesty:** Bar charts start at zero; sample caveat (`1M` trip sample) & weather veracity note clearly stated.
6. **Clarity:** Message titles (*"Weekday 17:00 Commute Peak..."*), units (`min`, `%`, `°F`), direct labels, zero chart junk.
7. **Trust:** Page 5 displays exact Bronze/Silver/Quarantine reconciliation, pipeline stack, and definitions.
8. **Performance:** All visuals read strictly from small pre-aggregated Gold CSVs (`11` to `2,204` rows), so every page loads in `< 2 seconds`.
