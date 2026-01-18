# Databricks notebook source
"""
Bronze Layer Ingestion Notebook

Ingests raw feature usage events from CSV/JSON sources into Bronze layer (Delta tables).
- Reads from input path (CSV format)
- Enforces schema and normalizes timestamps
- Writes to partitioned Delta tables in Bronze layer
- Creates database and table for downstream consumption
"""
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

# ----------------------------
# Configuration
# ----------------------------
# Get parameters from widgets (if set by ADF), otherwise use defaults
def get_widget_or_default(widget_name, default_value):
    """Helper to get widget value or default"""
    try:
        widgets = [w.name for w in dbutils.widgets.getAll()] if hasattr(dbutils.widgets, 'getAll') else []
        if widget_name in widgets:
            return dbutils.widgets.get(widget_name)
        return default_value
    except:
        return default_value

INPUT_PATH = get_widget_or_default("input_path", "dbfs:/FileStore/wfa/sample_events.csv")
BRONZE_PATH = get_widget_or_default("bronze_path", "dbfs:/FileStore/wfa/bronze/feature_events_raw")
DB_NAME = "wfa"
BRONZE_TABLE = f"{DB_NAME}.bronze_feature_events_raw"

# ----------------------------
# Schema Definition (Raw Event Schema)
# ----------------------------
schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("feature_name", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_timestamp", StringType(), True),  # Will parse to timestamp below
    StructField("os_version", StringType(), True),
    StructField("region", StringType(), True),
])

# Create database if it doesn't exist
spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_NAME}")

# ----------------------------
# Read and Normalize Raw Events
# ----------------------------
print(f"Reading raw events from: {INPUT_PATH}")

raw_df = (
    spark.read.format("csv")
    .option("header", "true")
    .schema(schema)
    .load(INPUT_PATH)
    .withColumn("event_timestamp", F.to_timestamp("event_timestamp"))
    .withColumn("ingestion_ts", F.current_timestamp())  # Track when this record was ingested
    .withColumn("event_date", F.to_date("event_timestamp"))  # Partition column for performance
)

print(f"Read {raw_df.count()} raw events")

# ----------------------------
# Write to Bronze Layer (Delta Format)
# ----------------------------
print(f"Writing to Bronze table: {BRONZE_TABLE} at {BRONZE_PATH}")

(
    raw_df.write.format("delta")
    .mode("append")  # Append mode for incremental loads
    .partitionBy("event_date")  # Partition by date for query performance
    .save(BRONZE_PATH)
)

# Create or replace table reference
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {BRONZE_TABLE}
    USING DELTA
    LOCATION '{BRONZE_PATH}'
""")

# Refresh table to ensure metadata is up to date
spark.sql(f"ALTER TABLE {BRONZE_TABLE} SET TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true)")

# Display sample records
print(f"\nSample Bronze records:")
display(raw_df.limit(20))

print(f"\n✓ Successfully wrote Bronze table: {BRONZE_TABLE}")
print(f"  Location: {BRONZE_PATH}")
print(f"  Record count: {raw_df.count()}")
