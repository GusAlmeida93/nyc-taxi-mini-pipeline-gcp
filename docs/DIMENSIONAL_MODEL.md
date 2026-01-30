# NYC Yellow Taxi Dimensional Model

## Overview

This document describes the dimensional model for NYC Yellow Taxi trip data. The model follows a star schema design optimized for analytical queries on taxi trip patterns, revenue analysis, and operational insights.

**Data Source**: NYC Taxi and Limousine Commission (TLC) Yellow Taxi Trip Records  
**Time Period**: 2024 (January - December)  
**Total Records**: ~40 million trips  
**Storage Format**: Apache Iceberg tables  
**Location**: `data/dimensional/nyc_taxi/`

---

## Star Schema Design

```mermaid
erDiagram
    fact_trip }|--|| dim_location_pu : "pickup_location_key"
    fact_trip }|--|| dim_location_do : "dropoff_location_key"
    fact_trip }|--|| dim_date_pu : "pickup_date_key"
    fact_trip }|--|| dim_date_do : "dropoff_date_key"
    fact_trip }|--|| dim_time_pu : "pickup_time_key"
    fact_trip }|--|| dim_time_do : "dropoff_time_key"
    fact_trip }|--|| dim_vendor : "vendor_key"
    fact_trip }|--|| dim_rate_code : "rate_code_key"
    fact_trip }|--|| dim_payment_type : "payment_type_key"

    fact_trip {
        int trip_key PK
        int pickup_location_key FK
        int dropoff_location_key FK
        int pickup_date_key FK
        int dropoff_date_key FK
        int pickup_time_key FK
        int dropoff_time_key FK
        int vendor_key FK
        int rate_code_key FK
        int payment_type_key FK
        long passenger_count
        double trip_distance_miles
        double trip_duration_minutes
        double fare_amount
        double extra_amount
        double mta_tax
        double tip_amount
        double tolls_amount
        double improvement_surcharge
        double congestion_surcharge
        double airport_fee
        double total_amount
        string store_and_fwd_flag
        timestamp pickup_datetime
        timestamp dropoff_datetime
    }

    dim_location_pu {
        int location_key PK
        string borough
        string zone_name
        string service_zone
        date effective_start_date
        date effective_end_date
        boolean is_current
        string row_hash
    }

    dim_date_pu {
        int date_key PK
        date full_date
        int year
        int quarter
        int month
        int day
        int day_of_week
        string day_name
        string month_name
        boolean is_weekend
    }

    dim_time_pu {
        int time_key PK
        int hour
        string time_period
        boolean is_rush_hour
    }

    dim_vendor {
        int vendor_key PK
        string vendor_name
        date effective_start_date
        date effective_end_date
        boolean is_current
        string row_hash
    }

    dim_rate_code {
        int rate_code_key PK
        string rate_code_name
        date effective_start_date
        date effective_end_date
        boolean is_current
        string row_hash
    }

    dim_payment_type {
        int payment_type_key PK
        string payment_type_name
        date effective_start_date
        date effective_end_date
        boolean is_current
        string row_hash
    }
```

---

## Fact Table: `fact_trip`

### Grain

**One row per completed taxi trip.** This is a transaction fact table where each record represents a single taxi ride from pickup to dropoff.

### Schema

| Column | Type | Description |
|--------|------|-------------|
| `trip_key` | INT | Surrogate key (hash of VendorID + timestamps + locations) |
| `pickup_location_key` | INT | FK to dim_location for pickup zone |
| `dropoff_location_key` | INT | FK to dim_location for dropoff zone |
| `pickup_date_key` | INT | FK to dim_date (YYYYMMDD format) |
| `dropoff_date_key` | INT | FK to dim_date (YYYYMMDD format) |
| `pickup_time_key` | INT | FK to dim_time (hour 0-23) |
| `dropoff_time_key` | INT | FK to dim_time (hour 0-23) |
| `vendor_key` | INT | FK to dim_vendor |
| `rate_code_key` | INT | FK to dim_rate_code |
| `payment_type_key` | INT | FK to dim_payment_type |
| `passenger_count` | LONG | Number of passengers |
| `trip_distance_miles` | DOUBLE | Trip distance in miles |
| `trip_duration_minutes` | DOUBLE | Calculated trip duration |
| `fare_amount` | DOUBLE | Base fare amount |
| `extra_amount` | DOUBLE | Extra charges (rush hour, overnight) |
| `mta_tax` | DOUBLE | MTA state surcharge |
| `tip_amount` | DOUBLE | Tip amount (credit card only) |
| `tolls_amount` | DOUBLE | Toll charges |
| `improvement_surcharge` | DOUBLE | Improvement surcharge |
| `congestion_surcharge` | DOUBLE | Congestion pricing surcharge |
| `airport_fee` | DOUBLE | Airport pickup/dropoff fee |
| `total_amount` | DOUBLE | Total charged to passenger |
| `store_and_fwd_flag` | STRING | Degenerate dimension (Y/N) |
| `pickup_datetime` | TIMESTAMP | Original pickup timestamp |
| `dropoff_datetime` | TIMESTAMP | Original dropoff timestamp |

### Measures

| Measure | Type | Description |
|---------|------|-------------|
| `passenger_count` | Additive | Sum of passengers transported |
| `trip_distance_miles` | Additive | Total miles traveled |
| `trip_duration_minutes` | Additive | Total trip time |
| `fare_amount` | Additive | Base fare revenue |
| `total_amount` | Additive | Total revenue |
| `tip_amount` | Additive | Total tips received |

### Partitioning

**Partitioned by**: `month(pickup_datetime)`

This creates 12 partitions for 2024 data, enabling:
- Efficient time-range queries (partition pruning)
- Aligned with raw layer partitioning for consistent processing
- Optimal file sizes for query performance

---

## Dimension Tables

### `dim_location`

Geographic dimension representing NYC taxi zones. **Implements SCD Type 2** for historical tracking.

| Column | Type | Description |
|--------|------|-------------|
| `location_key` | INT | Natural key (same as TLC LocationID) |
| `borough` | STRING | NYC borough (Manhattan, Brooklyn, Queens, Bronx, Staten Island, EWR) |
| `zone_name` | STRING | Neighborhood/zone name |
| `service_zone` | STRING | Service zone type (Yellow Zone, Boro Zone, Airports, EWR) |
| `effective_start_date` | DATE | When this version became active |
| `effective_end_date` | DATE | When superseded (NULL = current) |
| `is_current` | BOOLEAN | Flag for current record |
| `row_hash` | STRING | SHA-256 hash of tracked attributes |

**Source**: `taxi_zone_lookup.csv` from NYC TLC  
**Row Count**: 266+ (265 zones + 1 unknown, plus historical versions)  
**SCD Type**: 2 (tracks historical changes)

**Special Values**:
- `location_key = -1`: Unknown location (for NULL references)
- `location_key = 264`: Unknown zone
- `location_key = 265`: Outside of NYC

### `dim_date`

Calendar dimension for date-based analysis.

| Column | Type | Description |
|--------|------|-------------|
| `date_key` | INT | Primary key (YYYYMMDD format) |
| `full_date` | DATE | Full date value |
| `year` | INT | Year (2023-2025) |
| `quarter` | INT | Quarter (1-4) |
| `month` | INT | Month (1-12) |
| `day` | INT | Day of month (1-31) |
| `day_of_week` | INT | Day of week (1=Sunday, 7=Saturday) |
| `day_name` | STRING | Day name (Monday, Tuesday, etc.) |
| `month_name` | STRING | Month name (January, February, etc.) |
| `is_weekend` | BOOLEAN | Weekend flag (Saturday/Sunday) |

**Source**: Generated  
**Row Count**: 430 (Dec 2023 - Feb 2025)

**Special Values**:
- `date_key = -1`: Unknown date (1900-01-01)

### `dim_time`

Time-of-day dimension for hourly analysis.

| Column | Type | Description |
|--------|------|-------------|
| `time_key` | INT | Primary key (0-23) |
| `hour` | INT | Hour of day (0-23) |
| `time_period` | STRING | Period of day |
| `is_rush_hour` | BOOLEAN | Rush hour flag |

**Time Periods**:
- Morning: 5:00 AM - 11:59 AM
- Afternoon: 12:00 PM - 4:59 PM
- Evening: 5:00 PM - 8:59 PM
- Night: 9:00 PM - 4:59 AM

**Rush Hours**: 7-9 AM and 4-7 PM

**Source**: Generated  
**Row Count**: 25 (24 hours + 1 unknown)

**Special Values**:
- `time_key = -1`: Unknown time

### `dim_vendor`

Taxi technology provider dimension. **Implements SCD Type 2** for historical tracking.

| Column | Type | Description |
|--------|------|-------------|
| `vendor_key` | INT | Natural key |
| `vendor_name` | STRING | Vendor name |
| `effective_start_date` | DATE | When this version became active |
| `effective_end_date` | DATE | When superseded (NULL = current) |
| `is_current` | BOOLEAN | Flag for current record |
| `row_hash` | STRING | SHA-256 hash of tracked attributes |

**Reference Data**:

| Key | Vendor Name |
|-----|-------------|
| 1 | Creative Mobile Technologies |
| 2 | Curb Mobility |
| 6 | Myle Technologies |
| 7 | Helix |
| -1 | Unknown |

**Source**: Static mapping from TLC data dictionary  
**Row Count**: 5+  
**SCD Type**: 2 (tracks historical changes)

### `dim_rate_code`

Fare rate code dimension. **Implements SCD Type 2** for historical tracking.

| Column | Type | Description |
|--------|------|-------------|
| `rate_code_key` | INT | Natural key |
| `rate_code_name` | STRING | Rate code description |
| `effective_start_date` | DATE | When this version became active |
| `effective_end_date` | DATE | When superseded (NULL = current) |
| `is_current` | BOOLEAN | Flag for current record |
| `row_hash` | STRING | SHA-256 hash of tracked attributes |

**Reference Data**:

| Key | Rate Code Name |
|-----|----------------|
| 1 | Standard |
| 2 | JFK |
| 3 | Newark |
| 4 | Nassau/Westchester |
| 5 | Negotiated |
| 6 | Group ride |
| 99 | Unknown |
| -1 | Unknown |

**Source**: Static mapping from TLC data dictionary  
**Row Count**: 8+  
**SCD Type**: 2 (tracks historical changes)

### `dim_payment_type`

Payment method dimension. **Implements SCD Type 2** for historical tracking.

| Column | Type | Description |
|--------|------|-------------|
| `payment_type_key` | INT | Natural key |
| `payment_type_name` | STRING | Payment type description |
| `effective_start_date` | DATE | When this version became active |
| `effective_end_date` | DATE | When superseded (NULL = current) |
| `is_current` | BOOLEAN | Flag for current record |
| `row_hash` | STRING | SHA-256 hash of tracked attributes |

**Reference Data**:

| Key | Payment Type |
|-----|--------------|
| 0 | Unknown |
| 1 | Credit card |
| 2 | Cash |
| 3 | No charge |
| 4 | Dispute |
| 5 | Unknown |
| 6 | Voided trip |
| -1 | Unknown |

**Source**: Static mapping from TLC data dictionary  
**Row Count**: 8+  
**SCD Type**: 2 (tracks historical changes)

---

## Data Quality Rules

### Filtering Rules

Records are excluded from `fact_trip` if they meet any of the following conditions:

| Rule | Filter Condition | Rationale |
|------|------------------|-----------|
| Null pickup timestamp | `tpep_pickup_datetime IS NULL` | Cannot determine when trip started |
| Null dropoff timestamp | `tpep_dropoff_datetime IS NULL` | Cannot determine when trip ended |
| Negative duration | `tpep_dropoff_datetime <= tpep_pickup_datetime` | Invalid trip (dropoff before pickup) |
| Negative distance | `trip_distance < 0` | Invalid measurement |
| Negative total | `total_amount < 0` | Invalid fare (likely data error) |

### Transformation Rules

| Field | Transformation | Rationale |
|-------|----------------|-----------|
| `trip_duration_minutes` | `(dropoff - pickup) / 60` | Derived measure for trip length analysis |
| `passenger_count` | `COALESCE(value, 0)` | Default to 0 for NULL |
| All dimension keys | `COALESCE(value, -1)` | Map NULL to unknown (-1) |

### Data Quality Summary

| Metric | Value |
|--------|-------|
| Raw records | ~41 million |
| Fact records | ~40 million |
| Filtered records | ~1 million (~2.5%) |

---

## Modeling Decisions

### Decision 1: Single Fact Table

**Choice**: One fact table (`fact_trip`) for all trip data

**Rationale**:
- Trip data represents a single business process (taxi rides)
- Natural grain is one row per trip
- All measures share the same dimensionality
- Simplifies query patterns for analysts

**Alternatives Considered**:
- Separate fact tables by vendor or payment type (rejected: adds complexity without benefit)

### Decision 2: Conformed Location Dimension

**Choice**: Single `dim_location` used for both pickup and dropoff (role-playing dimension)

**Rationale**:
- Same set of locations for pickup and dropoff
- Enables consistent location analysis
- Reduces redundancy

**Usage**:
```sql
-- Join for pickup location
JOIN dim_location pu ON fact_trip.pickup_location_key = pu.location_key
-- Join for dropoff location
JOIN dim_location do ON fact_trip.dropoff_location_key = do.location_key
```

### Decision 3: Separate Date and Time Dimensions

**Choice**: Separate `dim_date` and `dim_time` instead of combined datetime dimension

**Rationale**:
- Enables independent filtering on date ranges and time-of-day
- Reduces dimension cardinality (430 dates × 24 hours vs 10,320 combinations)
- Supports common analysis patterns (weekend vs weekday, rush hour analysis)

### Decision 4: Month Partitioning Strategy

**Choice**: Partition `fact_trip` by `month(pickup_datetime)`

**Rationale**:
- Matches raw layer partitioning for consistent processing
- 12 partitions provide good balance of pruning efficiency and file count
- Aligns with typical monthly reporting cycles
- Optimal file sizes (~3M records per partition)

**Alternatives Considered**:
- Daily partitioning (rejected: too many small files)
- Yearly partitioning (rejected: insufficient pruning for monthly queries)

### Decision 5: Hash-Based Surrogate Keys

**Choice**: Generate `trip_key` using hash function

**Rationale**:
- Deterministic: same inputs always produce same key
- Enables idempotent rebuilds without key management
- Natural key combination (VendorID + timestamps + locations) is too wide for joins

**Hash Inputs**:
```
hash(VendorID, pickup_datetime, dropoff_datetime, PULocationID, DOLocationID)
```

### Decision 6: Incremental Updates with MERGE

**Choice**: Use MERGE INTO for fact table, SCD Type 2 for dimensions

**Rationale**:
- Prevents duplicate records on re-runs
- Tracks historical changes in dimensions
- Enables incremental processing
- More efficient than full rebuild for large datasets

**Implementation**:
- Fact table: MERGE on `trip_key` (hash of natural keys)
- Dimensions: SCD Type 2 with change detection via `row_hash`
- Static dimensions (dim_date, dim_time): Full rebuild each run

### Decision 7: SCD Type 2 for Dimensions

**Choice**: Implement Type 2 SCD for reference dimensions

**Rationale**:
- Enables historical analysis of dimension changes
- Maintains audit trail of attribute modifications
- Uses `row_hash` for efficient change detection

**SCD Type 2 Columns**:
- `effective_start_date`: When this version became active
- `effective_end_date`: When superseded (NULL = current)
- `is_current`: Flag for current record
- `row_hash`: SHA-256 hash of tracked attributes

**Affected Dimensions**: dim_location, dim_vendor, dim_rate_code, dim_payment_type  
**Static Dimensions**: dim_date, dim_time (regenerated each run, no SCD needed)

---

## Usage Examples

### Total Revenue by Borough

```sql
SELECT 
    pu.borough AS pickup_borough,
    SUM(f.total_amount) AS total_revenue,
    COUNT(*) AS trip_count
FROM dimensional.nyc_taxi.fact_trip f
JOIN dimensional.nyc_taxi.dim_location pu 
    ON f.pickup_location_key = pu.location_key
    AND pu.is_current = true
GROUP BY pu.borough
ORDER BY total_revenue DESC;
```

### Average Trip Duration by Time of Day

```sql
SELECT 
    t.time_period,
    t.is_rush_hour,
    AVG(f.trip_duration_minutes) AS avg_duration,
    AVG(f.trip_distance_miles) AS avg_distance
FROM dimensional.nyc_taxi.fact_trip f
JOIN dimensional.nyc_taxi.dim_time t 
    ON f.pickup_time_key = t.time_key
GROUP BY t.time_period, t.is_rush_hour
ORDER BY t.time_period;
```

### Monthly Revenue Trend

```sql
SELECT 
    d.year,
    d.month,
    d.month_name,
    SUM(f.total_amount) AS total_revenue,
    SUM(f.tip_amount) AS total_tips,
    COUNT(*) AS trip_count
FROM dimensional.nyc_taxi.fact_trip f
JOIN dimensional.nyc_taxi.dim_date d 
    ON f.pickup_date_key = d.date_key
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;
```

### Payment Type Analysis

```sql
SELECT 
    pt.payment_type_name,
    COUNT(*) AS trip_count,
    SUM(f.total_amount) AS total_revenue,
    AVG(f.tip_amount) AS avg_tip
FROM dimensional.nyc_taxi.fact_trip f
JOIN dimensional.nyc_taxi.dim_payment_type pt 
    ON f.payment_type_key = pt.payment_type_key
    AND pt.is_current = true
GROUP BY pt.payment_type_name
ORDER BY trip_count DESC;
```

### Weekend vs Weekday Comparison

```sql
SELECT 
    CASE WHEN d.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    AVG(f.trip_distance_miles) AS avg_distance,
    AVG(f.total_amount) AS avg_fare,
    AVG(f.trip_duration_minutes) AS avg_duration
FROM dimensional.nyc_taxi.fact_trip f
JOIN dimensional.nyc_taxi.dim_date d 
    ON f.pickup_date_key = d.date_key
GROUP BY d.is_weekend;
```

---

## Technical Details

### Storage Format

- **Table Format**: Apache Iceberg v2
- **File Format**: Parquet
- **Compression**: ZSTD
- **Catalog**: Hadoop catalog (file-based)

### File Organization

```
data/dimensional/nyc_taxi/
├── fact_trip/
│   ├── data/
│   │   ├── pickup_datetime_month=2024-01/
│   │   ├── pickup_datetime_month=2024-02/
│   │   └── ... (12 partitions)
│   └── metadata/
├── dim_location/
├── dim_date/
├── dim_time/
├── dim_vendor/
├── dim_rate_code/
└── dim_payment_type/
```

### Build Job

**Location**: `jobs/build_dimensional_model/`

**Execution**:
```bash
docker compose run --rm build-dimensional-model
```

**Dependencies**:
- Requires raw layer tables to exist (`raw.nyc_taxi.trip_data`, `raw.nyc_taxi.taxi_zone_lookup`)
- PySpark 3.5+ with Iceberg 1.7.1

---

## Changelog

| Date | Version | Changes |
|------|---------|---------|
| 2026-01 | 2.0 | Added SCD Type 2 for dimensions, MERGE for fact table |
| 2024-01 | 1.0 | Initial dimensional model release |
