# Windows Feature Adoption & Usage Analytics Platform

This project implements an end-to-end data engineering pipeline to measure **feature adoption**, **funnels**, and **retention** for Windows-like product features using an Azure-native stack:

- **Azure Data Factory (ADF)** for orchestration
- **Azure Databricks (PySpark / Spark SQL)** for distributed processing
- **Azure Data Lake Storage Gen2 (ADLS)** for Bronze/Silver/Gold storage
- **Delta Lake** tables for reliable, queryable analytics datasets

## Architecture

This pipeline follows the **Medallion (Bronze/Silver/Gold) Architecture** pattern:

### 1. Bronze Layer (Raw Events)
- **Purpose**: Ingest raw feature usage events from CSV/JSON sources
- **Storage**: Delta tables partitioned by `event_date`
- **Table**: `wfa.bronze_feature_events_raw`
- **Processing**:
  - Schema enforcement
  - Timestamp normalization
  - Add ingestion timestamp metadata

### 2. Silver Layer (Clean + Standardized)
- **Purpose**: Clean, validate, and standardize raw events
- **Storage**: Delta tables partitioned by `event_date` and `feature_name`
- **Tables**:
  - `wfa.silver_feature_events_clean` (valid records)
  - `wfa.silver_feature_events_quarantine` (invalid records)
- **Processing**:
  - Field standardization (trim, case normalization)
  - Schema validation and null checks
  - Event type validation
  - Deduplication (keep latest by ingestion timestamp)
  - Late-arriving event handling (watermarking)

### 3. Gold Layer (Analytics-Ready)
- **Purpose**: Business-ready metrics for dashboards and analysis
- **Storage**: Delta tables partitioned by date
- **Tables**:
  - `wfa.gold_feature_adoption_daily` - Daily active users per feature
  - `wfa.gold_feature_funnel_daily` - Funnel conversion rates (exposed → enabled → used)
  - `wfa.gold_feature_retention_cohorts` - Day-1 and Day-7 retention by feature and cohort

## Dataset Schema

Each event represents a user interaction with a Windows feature:

| Field | Type | Description | Example |
|------|------|-------------|---------|
| user_id | string | Unique user identifier | `u_001` |
| device_id | string | Unique device identifier | `d_100` |
| feature_name | string | Name of the Windows feature | `Snap Layouts` |
| event_type | string | Type of interaction | `exposed`, `enabled`, `used`, `disabled` |
| event_timestamp | timestamp | When the event occurred | `2026-01-10 10:01:00` |
| os_version | string | Windows OS version | `11.0.22621` |
| region | string | Geographic region | `US`, `UK`, `IN` |

### Event Types
- **exposed**: Feature was shown/presented to the user
- **enabled**: User enabled/turned on the feature
- **used**: User actively used the feature
- **disabled**: User disabled the feature

## Table Naming Convention (Microsoft-style)

**Database**: `wfa` (Windows Feature Adoption)

**Bronze Tables**:
- `wfa.bronze_feature_events_raw`

**Silver Tables**:
- `wfa.silver_feature_events_clean`
- `wfa.silver_feature_events_quarantine`

**Gold Tables**:
- `wfa.gold_feature_adoption_daily`
- `wfa.gold_feature_funnel_daily`
- `wfa.gold_feature_retention_cohorts`

**Storage Paths** (example):
- `dbfs:/FileStore/wfa/bronze/feature_events_raw/`
- `dbfs:/FileStore/wfa/silver/feature_events_clean/`
- `dbfs:/FileStore/wfa/gold/feature_adoption_daily/`

> Note: In production, replace `dbfs:/FileStore/` with ADLS Gen2 paths: `abfss://<container>@<storage>.dfs.core.windows.net/wfa/...`

## Repository Structure

```
Windows-Feature-Adoption/
├── databricks/
│   └── notebooks/
│       ├── bronze_ingestion.py          # Bronze layer ingestion
│       ├── silver_transformations.py    # Silver layer cleaning & validation
│       ├── data_quality_checks.py       # DQ validation and reporting
│       └── gold_feature_adoption.py     # Gold layer analytics (adoption, funnel, retention)
├── adf/
│   └── pipeline_windows_feature_adoption.json  # ADF pipeline definition
├── data/
│   └── sample_events.csv                # Sample synthetic event data
└── README.md                            # This file
```

## Orchestration (Azure Data Factory)

The ADF pipeline orchestrates the following activities in sequence:

1. **NB_Bronze_Ingestion** → Ingest raw events to Bronze
2. **NB_Silver_Transformations** → Clean and validate (depends on Bronze)
3. **NB_Data_Quality_Checks** → Validate Silver data quality (depends on Silver)
4. **NB_Gold_Metrics** → Generate adoption/funnel/retention metrics (depends on DQ)

**Pipeline Features**:
- Activity dependencies (Bronze → Silver → DQ → Gold)
- Retry logic (2 retries for Bronze/Silver, 1 for DQ/Gold)
- Parameterized paths and configuration
- Timeout handling (12 hours for heavy transforms, 6 hours for DQ)

### ADF Setup Requirements

1. **Create Linked Service**: `LS_AzureDatabricks`
   - Configure with your Azure Databricks workspace URL and access token

2. **Upload Notebooks**: Upload all notebooks to Databricks at `/Shared/wfa/`

3. **Import Pipeline**: Import `pipeline_windows_feature_adoption.json` into your ADF factory

4. **Set Parameters**: Adjust default parameters if needed (paths, max_late_days, etc.)

## How to Run

### Option 1: Run via Azure Data Factory (Recommended)

1. Configure the Databricks linked service in ADF
2. Upload notebooks to Databricks workspace at `/Shared/wfa/`
3. Upload `data/sample_events.csv` to DBFS or ADLS
4. Import the ADF pipeline JSON
5. Trigger the pipeline (manual or scheduled)

### Option 2: Run Notebooks Manually in Databricks

1. **Upload Sample Data**:
   ```bash
   # Upload CSV to DBFS
   databricks fs cp data/sample_events.csv dbfs:/FileStore/wfa/sample_events.csv
   ```

2. **Run Notebooks in Order**:
   - Execute `bronze_ingestion.py`
   - Execute `silver_transformations.py`
   - Execute `data_quality_checks.py`
   - Execute `gold_feature_adoption.py`

### Option 3: Configure for Production (ADLS Gen2)

Replace DBFS paths with ADLS Gen2 paths in notebooks:

```python
# Example ADLS path format
BRONZE_PATH = "abfss://bronze@myadls.dfs.core.windows.net/wfa/bronze/feature_events_raw"
```

Ensure Databricks cluster has access to ADLS Gen2 (via Service Principal or Managed Identity).

## Output Tables & Metrics

### 1. Feature Adoption Metrics (`gold_feature_adoption_daily`)

Daily active users per feature:

| Column | Description |
|--------|-------------|
| event_date | Date of the events |
| feature_name | Name of the feature |
| daily_active_users | Distinct users who enabled or used the feature |
| daily_active_devices | Distinct devices |
| event_count | Total event count |
| enabled_users | Users who enabled the feature |
| used_users | Users who used the feature |

**Example Query**:
```sql
SELECT * FROM wfa.gold_feature_adoption_daily
WHERE event_date >= '2026-01-10'
ORDER BY event_date DESC, daily_active_users DESC;
```

### 2. Funnel Analysis (`gold_feature_funnel_daily`)

Conversion rates through the funnel: Exposed → Enabled → Used

| Column | Description |
|--------|-------------|
| event_date | Date of the events |
| feature_name | Name of the feature |
| exposed_users | Users who saw the feature |
| enabled_users | Users who enabled it |
| used_users | Users who used it |
| enabled_rate | enabled_users / exposed_users |
| used_rate | used_users / enabled_users |
| exposed_to_used_rate | used_users / exposed_users |

**Example Query**:
```sql
SELECT 
    event_date,
    feature_name,
    exposed_users,
    enabled_users,
    used_users,
    ROUND(enabled_rate * 100, 2) as enabled_pct,
    ROUND(used_rate * 100, 2) as used_pct
FROM wfa.gold_feature_funnel_daily
ORDER BY event_date DESC;
```

### 3. Retention Cohorts (`gold_feature_retention_cohorts`)

Day-1 and Day-7 retention by feature and cohort date:

| Column | Description |
|--------|-------------|
| feature_name | Name of the feature |
| cohort_date | First day user used/enabled the feature |
| cohort_size | Total users in this cohort |
| retained_d1_users | Users who returned on cohort_date + 1 day |
| retained_d7_users | Users who returned on cohort_date + 7 days |
| retention_d1 | D1 retention rate (retained_d1_users / cohort_size) |
| retention_d7 | D7 retention rate (retained_d7_users / cohort_size) |

**Example Query**:
```sql
SELECT 
    feature_name,
    cohort_date,
    cohort_size,
    ROUND(retention_d1 * 100, 2) as d1_retention_pct,
    ROUND(retention_d7 * 100, 2) as d7_retention_pct
FROM wfa.gold_feature_retention_cohorts
ORDER BY cohort_date DESC;
```

## Data Quality Checks

The `data_quality_checks` notebook validates:

- **Row counts**: Total record counts
- **Null checks**: Missing values in critical fields (user_id, feature_name, event_type, etc.)
- **Duplicate detection**: Duplicate events (based on natural key)
- **Event type validation**: Invalid event types
- **Date range validation**: Min/max event dates

Quarantined records (invalid data) are written to `wfa.silver_feature_events_quarantine` for inspection and manual resolution.

## Design Choices & Best Practices

### 1. Medallion Architecture
- **Bronze**: Raw, immutable data
- **Silver**: Cleaned, validated, business-entity aligned
- **Gold**: Aggregated, analytics-ready metrics

### 2. Partitioning Strategy
- **Bronze**: Partition by `event_date` (time-based queries)
- **Silver**: Partition by `event_date` and `feature_name` (filtered queries)
- **Gold**: Partition by date columns for time-series analytics

### 3. Deduplication Logic
- Keep latest record by `ingestion_ts` for same (user, device, feature, event_type, event_timestamp)
- Prevents double-counting in analytics

### 4. Late-Event Handling
- Watermarking: Only process events within last N days (default: 30)
- Prevents processing very old events that could skew analytics
- Configurable via `max_late_days` parameter

### 5. Idempotent Pipelines
- Bronze: Append mode (incremental loads)
- Silver: Overwrite mode (idempotent transformation)
- Gold: Overwrite mode (idempotent aggregation)

### 6. Error Handling
- Invalid records quarantined (not deleted)
- DQ checks can fail pipeline (configurable via `fail_on_dupes`)
- Retry logic in ADF for transient failures

## Technology Stack

- **Azure Databricks**: Spark 3.x, PySpark, Delta Lake
- **Azure Data Factory**: Pipeline orchestration
- **Azure Data Lake Storage Gen2**: Object storage (or DBFS for dev/test)
- **Delta Lake**: ACID transactions, time travel, schema evolution
- **Python**: PySpark notebooks

## Sample Data

The included `data/sample_events.csv` contains synthetic events for:
- 10 users across multiple devices
- 3 features: Snap Layouts, Widgets, Focus Sessions
- Events spanning Jan 10-20, 2026
- All event types (exposed, enabled, used)
- Multiple regions (US, UK, IN, CA)

## Next Steps

1. **Production Deployment**:
   - Replace DBFS paths with ADLS Gen2
   - Configure Managed Identity for authentication
   - Set up scheduled triggers in ADF
   - Implement alerting for pipeline failures

2. **Enhanced Analytics**:
   - Weekly/Monthly active users (WAU/MAU)
   - Feature stickiness (DAU/MAU ratio)
   - Time-to-adoption metrics
   - Feature interaction analysis

3. **Data Quality**:
   - Implement Great Expectations or similar framework
   - Set up automated DQ monitoring dashboards
   - Implement data lineage tracking

4. **Performance Optimization**:
   - Z-ORDER by frequently queried columns
   - Optimize Delta tables (VACUUM, OPTIMIZE)
   - Consider materialized views for common queries

## Notes

- This project uses **synthetic/open data** to model Windows feature adoption patterns without relying on proprietary telemetry.
- The architecture mirrors enterprise pipelines used for product analytics and adoption tracking at Microsoft and other tech companies.
- All notebooks are designed to be modular, reusable, and production-ready.

## License

This project is provided as-is for demonstration and educational purposes.

---

**Author**: Windows Feature Adoption Analytics Team  
**Last Updated**: January 2026
