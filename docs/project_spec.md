# New York Taxi Trip Analytics Pipeline

## Spec-Building Document

---

# Project Overview

The New York Taxi Trip Analytics Pipeline is a data engineering project designed to ingest, process, transform, and analyze NYC taxi trip data.

The goal of this pipeline is to provide insights into taxi operations, passenger behavior, trip demand, and revenue trends using automated ELT workflows.

## Tech Stack

* Python
* Airflow
* PostgreSQL
* dbt
* SQL
* Docker
* GitHub

---

# Business Questions

The goal of this pipeline is to answer these questions:

1. Which pickup locations generate the highest revenue?
2. What are the busiest pickup and dropoff times?
3. What is the average trip distance and fare amount?
4. Which days have the highest trip volume?
5. How long do trips usually take?
6. Which payment method is used most?
7. Which vendor handles the most trips?
8. What are the peak traffic hours in NYC taxi operations?

---

# Business Metrics (KPIs)

| KPI                      | Description                          |
| ------------------------ | ------------------------------------ |
| Total Trips              | Total taxi trips processed           |
| Total Revenue            | Sum of all trip fares                |
| Average Fare Amount      | Average fare per trip                |
| Average Trip Distance    | Average miles traveled               |
| Average Trip Duration    | Average trip time                    |
| Peak Hour Trips          | Highest trips in one hour            |
| Successful Pipeline Runs | Percentage successful DAG executions |
| Data Freshness           | Latest available trip timestamp      |
| Failed Records           | Invalid or rejected records          |
| Processing Runtime       | Total pipeline execution time        |

---

# Pipeline Architecture

```text
NYC Taxi Data Source
        ↓
Python Extraction Scripts
        ↓
PostgreSQL Raw Layer
        ↓
Airflow Orchestration
        ↓
dbt Transformations
        ↓
Analytics / Mart Tables
        ↓
Dashboard / Reporting Layer
```

---

# Flow Diagram

```text
[ NYC Taxi Dataset/API ]
              ↓
     [ Python ETL ]
              ↓
     [ Raw Postgres ]
              ↓
    [ Airflow DAGs ]
              ↓
      [ dbt Models ]
              ↓
 [ Analytics Tables/Marts ]
              ↓
   [ Dashboard / BI Tool ]
```

---

# Data Layers

## 1. Raw Layer

Stores unprocessed taxi trip data exactly as received.

### Example Table

```sql
raw_taxi_trips
```

### Columns

* trip_id
* pickup_datetime
* dropoff_datetime
* passenger_count
* trip_distance
* fare_amount
* payment_type
* pickup_location_id
* dropoff_location_id

---

## 2. Staging Layer

Cleaned and standardized data.

### Example

```sql
stg_taxi_trips
```

### Transformations

* Remove nulls
* Standardize timestamps
* Handle duplicates
* Validate fare amounts
* Validate trip distance

---

## 3. Mart Layer

Business-ready analytics tables.

### Example Tables

```sql
fact_taxi_trips
```

```sql
dim_date
```

```sql
dim_location
```

```sql
dim_vendor
```

```sql
dim_payment
```

---

# Schema Design

# Fact Table

## fact_taxi_trips

| Column                | Description            |
| --------------------- | ---------------------- |
| trip_id               | Unique trip identifier |
| pickup_date_id        | FK to dim_date         |
| vendor_id             | FK to dim_vendor       |
| payment_id            | FK to dim_payment      |
| pickup_location_id    | FK to dim_location     |
| dropoff_location_id   | FK to dim_location     |
| fare_amount           | Total fare             |
| trip_distance         | Distance traveled      |
| trip_duration_minutes | Trip duration          |

---

# Data Quality Checks — Fact Table

## Checks

* No null trip_id
* Fare amount > 0
* Trip distance > 0
* No duplicate trips
* Valid foreign keys
* Pickup time < Dropoff time

### Example dbt Tests

```yaml
tests:
  - unique
  - not_null
  - relationships
```

---

# Dimension Tables

## dim_date

| Column       | Description       |
| ------------ | ----------------- |
| date_id      | Date key          |
| full_date    | Actual date       |
| day_name     | Monday, Tuesday   |
| month        | Month             |
| year         | Year              |
| weekend_flag | Weekend indicator |

### Data Quality Checks

* Unique date_id
* No missing dates

---

## dim_location

| Column      | Description         |
| ----------- | ------------------- |
| location_id | Location identifier |
| borough     | NYC borough         |
| zone        | Taxi zone           |

### Data Quality Checks

* No duplicate locations
* No null boroughs

---

## dim_vendor

| Column      | Description    |
| ----------- | -------------- |
| vendor_id   | Taxi vendor ID |
| vendor_name | Vendor name    |

### Data Quality Checks

* Unique vendor_id

---

## dim_payment

| Column       | Description     |
| ------------ | --------------- |
| payment_id   | Payment key     |
| payment_type | Cash, Card, etc |

### Data Quality Checks

* Accepted payment values only

---

# Airflow DAG Responsibilities

The DAG will:

1. Extract NYC taxi data
2. Load raw data into PostgreSQL
3. Trigger dbt transformations
4. Run data quality checks
5. Store pipeline metrics
6. Send alerts on failures

---

# Metrics Monitoring Table

### Example Table

```sql
pipeline_metrics
```

| Column          | Description        |
| --------------- | ------------------ |
| run_id          | DAG run identifier |
| rows_loaded     | Total rows loaded  |
| failed_records  | Invalid rows       |
| runtime_seconds | Pipeline runtime   |
| status          | success / failed   |
| processed_at    | Timestamp          |

---

# Expected Deliverables

* Automated Airflow DAGs
* PostgreSQL warehouse
* dbt transformation models
* Star schema design
* Data quality tests
* KPI dashboard
* Dockerized environment
* GitHub repository
* Documentation


