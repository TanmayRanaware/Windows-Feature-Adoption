# Databricks notebook source
"""
Data Quality Checks Notebook

Validates Silver layer data quality and reports metrics.
- Row count validation
- Null checks on critical fields
- Duplicate detection
- Event type validation
- Date range validation
- Optional: fail pipeline on critical issues
"""
from pyspark.sql import functions as F

# ----------------------------
# Configuration
# ----------------------------
def get_widget_or_default(widget_name, default_value):
    """Helper to get widget value or default"""
    try:
        widgets = [w.name for w in dbutils.widgets.getAll()] if hasattr(dbutils.widgets, 'getAll') else []
        if widget_name in widgets:
            return dbutils.widgets.get(widget_name)
        return default_value
    except:
        return default_value

SILVER_PATH = get_widget_or_default("silver_path", "dbfs:/FileStore/wfa/silver/feature_events_clean")
DB_NAME = "wfa"
SILVER_TABLE = f"{DB_NAME}.silver_feature_events_clean"
FAIL_ON_DUPES = get_widget_or_default("fail_on_dupes", "false").lower() == "true"

print(f"Running data quality checks on: {SILVER_TABLE}")

# ----------------------------
# Read Silver Data
# ----------------------------
silver_df = spark.read.format("delta").load(SILVER_PATH)

# ----------------------------
# Data Quality Checks
# ----------------------------
checks = {}

# Basic row count
checks["total_row_count"] = silver_df.count()

# Null checks on critical fields
checks["null_user_id_count"] = silver_df.filter(F.col("user_id").isNull()).count()
checks["null_device_id_count"] = silver_df.filter(F.col("device_id").isNull()).count()
checks["null_feature_name_count"] = silver_df.filter(F.col("feature_name").isNull()).count()
checks["null_event_type_count"] = silver_df.filter(F.col("event_type").isNull()).count()
checks["null_event_timestamp_count"] = silver_df.filter(F.col("event_timestamp").isNull()).count()

# Invalid event type check
checks["invalid_event_type_count"] = (
    silver_df
    .filter(~F.col("event_type").isin(["exposed", "enabled", "used", "disabled"]))
    .count()
)

# Duplicate check (based on natural key)
dup_cols = ["user_id", "device_id", "feature_name", "event_type", "event_timestamp"]
checks["duplicate_event_count"] = (
    silver_df
    .groupBy(*dup_cols)
    .count()
    .filter(F.col("count") > 1)
    .count()
)

# Date range validation
date_stats = silver_df.agg(
    F.min("event_date").alias("min_event_date"),
    F.max("event_date").alias("max_event_date")
).collect()[0]

checks["min_event_date"] = str(date_stats["min_event_date"])
checks["max_event_date"] = str(date_stats["max_event_date"])

# Unique user/feature counts
checks["unique_user_count"] = silver_df.select("user_id").distinct().count()
checks["unique_feature_count"] = silver_df.select("feature_name").distinct().count()

# Event type distribution
event_type_dist = (
    silver_df
    .groupBy("event_type")
    .count()
    .collect()
)

# ----------------------------
# Display Results
# ----------------------------
# Convert checks dict to DataFrame for display
dq_results = spark.createDataFrame(
    [(k, str(v)) for k, v in checks.items()], 
    ["check_name", "check_value"]
)

print("\n=== Data Quality Check Results ===")
display(dq_results)

print("\n=== Event Type Distribution ===")
for row in event_type_dist:
    print(f"  {row['event_type']}: {row['count']:,}")

# ----------------------------
# Validation Summary
# ----------------------------
print("\n=== Validation Summary ===")

has_errors = False
error_messages = []

if checks["null_user_id_count"] > 0:
    has_errors = True
    error_messages.append(f"Found {checks['null_user_id_count']} null user_id values")

if checks["null_feature_name_count"] > 0:
    has_errors = True
    error_messages.append(f"Found {checks['null_feature_name_count']} null feature_name values")

if checks["invalid_event_type_count"] > 0:
    has_errors = True
    error_messages.append(f"Found {checks['invalid_event_type_count']} invalid event_type values")

if checks["duplicate_event_count"] > 0:
    has_errors = True
    error_msg = f"Found {checks['duplicate_event_count']} sets of duplicate events"
    error_messages.append(error_msg)
    if FAIL_ON_DUPES:
        raise Exception(f"DQ Failed: {error_msg}")

if has_errors:
    print("⚠️  Warnings detected:")
    for msg in error_messages:
        print(f"   - {msg}")
else:
    print("✓ All critical checks passed")

print(f"\n✓ Data quality checks complete for: {SILVER_TABLE}")
print(f"  Total records: {checks['total_row_count']:,}")
print(f"  Unique users: {checks['unique_user_count']:,}")
print(f"  Unique features: {checks['unique_feature_count']:,}")
print(f"  Date range: {checks['min_event_date']} to {checks['max_event_date']}")
