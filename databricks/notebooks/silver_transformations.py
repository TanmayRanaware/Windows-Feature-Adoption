# Databricks notebook source
"""
Silver Layer Transformations Notebook

Transforms Bronze data into clean, standardized Silver layer tables.
- Standardizes fields (trim, case normalization)
- Enforces schema and validates event types
- Deduplicates events (keep latest by ingestion timestamp)
- Handles late-arriving events with watermarking
- Quarantines invalid records for inspection
"""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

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

BRONZE_PATH = get_widget_or_default("bronze_path", "dbfs:/FileStore/wfa/bronze/feature_events_raw")
SILVER_PATH = get_widget_or_default("silver_path", "dbfs:/FileStore/wfa/silver/feature_events_clean")
QUARANTINE_PATH = get_widget_or_default("quarantine_path", "dbfs:/FileStore/wfa/silver/feature_events_quarantine")
DB_NAME = "wfa"
SILVER_TABLE = f"{DB_NAME}.silver_feature_events_clean"
QUARANTINE_TABLE = f"{DB_NAME}.silver_feature_events_quarantine"

# Valid event types for validation
VALID_EVENT_TYPES = {"exposed", "enabled", "used", "disabled"}

spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_NAME}")

# ----------------------------
# Read Bronze Data
# ----------------------------
print(f"Reading from Bronze: {BRONZE_PATH}")
bronze_df = spark.read.format("delta").load(BRONZE_PATH)
print(f"Bronze record count: {bronze_df.count()}")

# ----------------------------
# Standardize and Normalize Fields
# ----------------------------
df = (
    bronze_df
    .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
    .withColumn("feature_name", F.trim(F.col("feature_name")))
    .withColumn("region", F.upper(F.trim(F.col("region"))))
    .withColumn("user_id", F.trim(F.col("user_id")))
    .withColumn("device_id", F.trim(F.col("device_id")))
)

# ----------------------------
# Data Quality Validation
# ----------------------------
# Define validity rules: required fields must be non-null, event_type must be valid
is_valid = (
    F.col("user_id").isNotNull() &
    F.col("device_id").isNotNull() &
    F.col("feature_name").isNotNull() &
    F.col("event_type").isNotNull() &
    F.col("event_timestamp").isNotNull() &
    F.col("event_type").isin(list(VALID_EVENT_TYPES))
)

# Separate valid and invalid records
quarantine_df = (
    df.filter(~is_valid)
    .withColumn("dq_reason", 
        F.when(F.col("user_id").isNull(), "missing_user_id")
         .when(F.col("device_id").isNull(), "missing_device_id")
         .when(F.col("feature_name").isNull(), "missing_feature_name")
         .when(F.col("event_type").isNull(), "missing_event_type")
         .when(F.col("event_timestamp").isNull(), "missing_event_timestamp")
         .when(~F.col("event_type").isin(list(VALID_EVENT_TYPES)), "invalid_event_type")
         .otherwise("unknown_validation_failure")
    )
)

clean_df = df.filter(is_valid)

print(f"Valid records: {clean_df.count()}")
print(f"Invalid records (quarantined): {quarantine_df.count()}")

# ----------------------------
# Deduplication
# ----------------------------
# Deduplicate based on: user_id, device_id, feature_name, event_type, event_timestamp
# Keep the record with the latest ingestion_ts if duplicates exist
dedup_cols = ["user_id", "device_id", "feature_name", "event_type", "event_timestamp"]

window_spec = Window.partitionBy(*dedup_cols).orderBy(F.col("ingestion_ts").desc())

clean_df = (
    clean_df
    .withColumn("rn", F.row_number().over(window_spec))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

print(f"Records after deduplication: {clean_df.count()}")

# ----------------------------
# Late-Arriving Event Handling (Watermarking)
# ----------------------------
# Filter out events older than MAX_LATE_DAYS from current date
# This prevents processing very old events that might corrupt analytics
MAX_LATE_DAYS = int(get_widget_or_default("max_late_days", "30"))
cutoff_date = F.date_sub(F.current_date(), MAX_LATE_DAYS)

# Keep events within the watermark window
clean_df = clean_df.filter(F.to_date("event_timestamp") >= cutoff_date)

# Recompute event_date partition column
clean_df = clean_df.withColumn("event_date", F.to_date("event_timestamp"))

print(f"Records after late-event filtering (max {MAX_LATE_DAYS} days): {clean_df.count()}")

# ----------------------------
# Write Silver Layer (Clean Data)
# ----------------------------
print(f"\nWriting to Silver table: {SILVER_TABLE} at {SILVER_PATH}")

(
    clean_df.write.format("delta")
    .mode("overwrite")  # Overwrite for idempotent runs (can be changed to merge for incremental)
    .option("overwriteSchema", "true")
    .partitionBy("event_date", "feature_name")  # Partition for query performance
    .save(SILVER_PATH)
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER_TABLE}
    USING DELTA
    LOCATION '{SILVER_PATH}'
""")

spark.sql(f"ALTER TABLE {SILVER_TABLE} SET TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true)")

# ----------------------------
# Write Quarantine Table (Invalid Records)
# ----------------------------
if quarantine_df.count() > 0:
    print(f"\nWriting quarantine records to: {QUARANTINE_TABLE} at {QUARANTINE_PATH}")
    
    (
        quarantine_df.write.format("delta")
        .mode("append")  # Append to quarantine (don't overwrite historical invalid records)
        .save(QUARANTINE_PATH)
    )
    
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {QUARANTINE_TABLE}
        USING DELTA
        LOCATION '{QUARANTINE_PATH}'
    """)

# Display sample records
print(f"\nSample Silver records:")
display(clean_df.limit(20))

print(f"\n✓ Successfully created Silver table: {SILVER_TABLE}")
print(f"  Location: {SILVER_PATH}")
print(f"  Clean record count: {clean_df.count()}")
if quarantine_df.count() > 0:
    print(f"  Quarantined record count: {quarantine_df.count()}")
