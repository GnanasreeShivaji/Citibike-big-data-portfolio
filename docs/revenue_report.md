# Revenue Report — Estimated 2023 Ride Revenue (1M-Trip Sample)

> **Estimate.** Built by applying Citi Bike's 2023 published per-ride fares to each validated trip in `fact_trips`. Excludes annual membership fees ($205/yr), day passes and sponsorship (not in the data). Member e-bike Manhattan $3 cap ignored. Logic: `src/revenue.py`.

## Pricing Assumptions (2023)

| Rider | Unlock | Classic included | Overage | E-bike |
| :--- | ---: | ---: | ---: | ---: |
| Casual | $4.49 | 30 min | $0.26/min | $0.26/min whole ride |
| Member | $0 | 45 min | $0.17/min | $0.17/min whole ride |

## Headline: **$1,272,377** from **965,899** trips (avg **$1.32/trip**)

| Segment | Trips | Est. Revenue | Revenue / Trip | Share of Revenue |
| :--- | ---: | ---: | ---: | ---: |
| casual · classic_bike | 159,932 | $890,982 | $5.57 | 70.0% |
| casual · electric_bike | 19,419 | $183,088 | $9.43 | 14.4% |
| member · electric_bike | 76,604 | $147,294 | $1.92 | 11.6% |
| member · classic_bike | 708,132 | $37,026 | $0.05 | 2.9% |
| casual · docked_bike | 1,812 | $13,988 | $7.72 | 1.1% |

## Monthly Revenue

| Month | Est. Revenue |
| :--- | ---: |
| 2023-01 | $55,902 |
| 2023-02 | $49,166 |
| 2023-03 | $67,978 |
| 2023-04 | $115,277 |
| 2023-05 | $144,009 |
| 2023-06 | $137,275 |
| 2023-07 | $158,737 |
| 2023-08 | $165,237 |
| 2023-09 | $128,701 |
| 2023-10 | $121,732 |
| 2023-11 | $74,198 |
| 2023-12 | $54,164 |

## Revenue per Day by Temperature Band

| Temp Band | Days | Avg Revenue / Day |
| :--- | ---: | ---: |
| Freezing (<32°F) | 35 | $1,742 |
| Cold (32-49°F) | 110 | $2,177 |
| Mild (50-64°F) | 86 | $3,853 |
| Warm (65-79°F) | 97 | $4,673 |
| Hot (>=80°F) | 37 | $5,063 |

## Top 10 Revenue Stations (by start station)

| Station | Departures | Est. Revenue |
| :--- | ---: | ---: |
| Central Park S & 6 Ave | 2,303 | $11,434 |
| 7 Ave & Central Park South | 2,380 | $10,947 |
| Grand Army Plaza & Central Park S | 2,115 | $9,058 |
| Broadway & W 58 St | 3,169 | $7,474 |
| 5 Ave & E 87 St | 1,693 | $6,846 |
| 10 Ave & W 14 St | 2,253 | $6,415 |
| 12 Ave & W 40 St | 2,393 | $6,123 |
| Central Park West & W 72 St | 1,831 | $5,798 |
| West St & Chambers St | 2,979 | $5,503 |
| Central Park West & W 68 St | 1,978 | $5,390 |

Reconciliation: trip-level, monthly, daily and station marts all total **$1,272,377** ✅
