# Data Dictionary — Nexlab NYC Taxi Data Platform

**Owner:** Phan Long Dao | **Last Updated:** 2026 | **Source:** NYC TLC Yellow Taxi Trip Records

---

## Table: `fact_trips` (Gold Zone)

**Grain:** One completed yellow taxi trip.
**Partition key:** `pickup_date` (DATE)
**Primary key:** `trip_id` (SHA-256 surrogate)
**Row count:** ~8–10M per month, ~1.4B total (2023–2025)

| Column | Type | Source Column | Nullable | Description |
|--------|------|--------------|----------|-------------|
| `trip_id` | STRING | Derived | No | SHA-256 of `VendorID + pickup_datetime + PULocationID`. Deterministic surrogate PK. |
| `date_key` | INTEGER | `tpep_pickup_datetime` | No | FK → `dim_date.date_key`. Format: YYYYMMDD. |
| `pu_zone_key` | INTEGER | `PULocationID` | No | FK → `dim_zone.zone_key`. Pickup location. |
| `do_zone_key` | INTEGER | `DOLocationID` | Yes | FK → `dim_zone.zone_key`. Dropoff location. Null if unknown. |
| `payment_key` | INTEGER | `payment_type` | Yes | FK → `dim_payment_type.payment_key`. |
| `vendor_id` | INTEGER | `VendorID` | Yes | 1=Creative Mobile Technologies, 2=VeriFone Inc. |
| `passenger_count` | INTEGER | `passenger_count` | Yes | Driver-reported. Nullable because some drivers don't enter it. |
| `trip_distance_miles` | DOUBLE | `trip_distance` | No | Trip distance in miles as reported by the taximeter. |
| `fare_amount` | DOUBLE | `fare_amount` | No | Metered fare. Min $2.50 (NYC flag-fall). Does not include surcharges or tips. |
| `tip_amount` | DOUBLE | `tip_amount` | No | Credit card tips only — cash tips are not captured. |
| `total_amount` | DOUBLE | `total_amount` | No | Total charged: fare + surcharges + tips + tolls. |
| `trip_duration_seconds` | INTEGER | Derived | No | `dropoff_datetime - pickup_datetime` in seconds. Valid range: 60–14,400. |
| `speed_mph` | DOUBLE | Derived | Yes | `trip_distance_miles / (trip_duration_seconds / 3600)`. Null if duration = 0. |
| `pu_borough` | STRING | `taxi_zones.Borough` (joined) | Yes | Pickup borough: Manhattan, Brooklyn, Queens, Bronx, Staten Island, EWR. |
| `do_borough` | STRING | `taxi_zones.Borough` (joined) | Yes | Dropoff borough. |
| `pu_zone_name` | STRING | `taxi_zones.Zone` (joined) | Yes | Human-readable pickup zone name, e.g. "JFK Airport". |
| `do_zone_name` | STRING | `taxi_zones.Zone` (joined) | Yes | Human-readable dropoff zone name. |
| `pickup_datetime` | TIMESTAMP | `tpep_pickup_datetime` | No | Trip start time (UTC). |
| `dropoff_datetime` | TIMESTAMP | `tpep_dropoff_datetime` | No | Trip end time (UTC). |
| `pickup_date` | DATE | Derived | No | Partition column. Date component of `pickup_datetime`. |
| `ingested_at` | TIMESTAMP | Pipeline | No | Timestamp when this row was written to Gold. |

---

## Table: `dim_date` (Gold Zone)

**Grain:** One calendar day.
**Primary key:** `date_key`
**Row count:** 1,826 rows (2022-01-01 to 2026-12-31)
**Generated:** Once on first pipeline run. Never modified.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `date_key` | INTEGER | No | YYYYMMDD format. e.g. 20230115. |
| `full_date` | DATE | No | ISO 8601 date. |
| `year` | INTEGER | No | Calendar year. |
| `quarter` | INTEGER | No | 1–4. |
| `month` | INTEGER | No | 1–12. |
| `month_name` | STRING | No | Full month name, e.g. "January". |
| `week_of_year` | INTEGER | No | ISO week number (1–53). |
| `day_of_week` | INTEGER | No | 0=Monday, 6=Sunday. |
| `day_name` | STRING | No | Full day name, e.g. "Monday". |
| `is_weekend` | BOOLEAN | No | True if Saturday or Sunday. |
| `is_holiday` | BOOLEAN | No | True if US Federal holiday (partial list). |

---

## Table: `dim_zone` (Gold Zone)

**Grain:** One NYC TLC taxi zone.
**Primary key:** `zone_key`
**Row count:** 264 rows (stable reference data, rarely changes)
**Source:** `taxi_zone_lookup.csv` from TLC website.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `zone_key` | INTEGER | No | Matches `LocationID` in raw TLC data. Range: 1–265. |
| `zone_name` | STRING | Yes | Human-readable zone name. e.g. "JFK Airport", "Times Sq/Theatre District". |
| `borough` | STRING | Yes | One of: Manhattan, Brooklyn, Queens, Bronx, Staten Island, EWR. |
| `service_zone` | STRING | Yes | One of: Yellow Zone, Boro Zone, Airports. |

---

## Table: `dim_payment_type` (Gold Zone)

**Grain:** One payment type.
**Primary key:** `payment_key`
**Row count:** 6 rows (seeded, never changes)

| payment_key | payment_description |
|-------------|---------------------|
| 1 | Credit card |
| 2 | Cash |
| 3 | No charge |
| 4 | Dispute |
| 5 | Unknown |
| 6 | Voided trip |

---

## Table: `mart_daily_zone_summary` (Gold Zone)

**Grain:** One row per `(pickup_date, pu_borough)`.
**Purpose:** Pre-aggregated for dashboard queries. Avoids scanning the full fact table for time-series charts.
**Row count:** ~365 days × 6 boroughs = ~2,190 rows per year. Total: ~6,570 rows.

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `pickup_date` | DATE | No | |
| `pu_borough` | STRING | No | |
| `total_trips` | BIGINT | No | Count of completed trips. |
| `total_revenue` | DOUBLE | No | Sum of `total_amount`. |
| `avg_fare` | DOUBLE | Yes | Average `fare_amount`. |
| `avg_trip_distance` | DOUBLE | Yes | Average `trip_distance_miles`. |
| `avg_tip_pct` | DOUBLE | Yes | Average `tip_amount / fare_amount`. Credit card trips only (cash tips = $0 in data). |
| `pct_credit_card` | DOUBLE | Yes | Fraction of trips paid by credit card (payment_key=1). |
| `rolling_7d_avg_trips` | DOUBLE | Yes | 7-day rolling average of `total_trips`, partitioned by borough. |
