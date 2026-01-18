# Databricks notebook source
"""
Gold Layer Feature Adoption Analytics Notebook

Creates analytics-ready Gold tables for feature adoption analysis:
1. Feature Adoption Metrics: Daily active users per feature (DAU-style metrics)
2. Funnel Analysis: Exposed → Enabled → Used conversion rates
3. Retention Cohorts: Day-1 and Day-7 retention by feature and cohort date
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

GOLD_ADOPTION_PATH = get_widget_or_default("gold_adoption_path", "dbfs:/FileStore/wfa/gold/feature_adoption_daily")
GOLD_FUNNEL_PATH = get_widget_or_default("gold_funnel_path", "dbfs:/FileStore/wfa/gold/feature_funnel_daily")
GOLD_RETENTION_PATH = get_widget_or_default("gold_retention_path", "dbfs:/FileStore/wfa/gold/feature_retention_cohorts")

DB_NAME = "wfa"
ADOPTION_TBL = f"{DB_NAME}.gold_feature_adoption_daily"
FUNNEL_TBL = f"{DB_NAME}.gold_feature_funnel_daily"
RETENTION_TBL = f"{DB_NAME}.gold_feature_retention_cohorts"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_NAME}")

print(f"Reading from Silver: {SILVER_PATH}")
df = spark.read.format("delta").load(SILVER_PATH)
print(f"Silver record count: {df.count()}")

# ============================================================================
# GOLD TABLE 1: Feature Adoption Metrics (Daily Active Users)
# ============================================================================
print("\n=== Creating Feature Adoption Metrics ===")

# DAU: Count distinct users per day who enabled or used each feature
adoption_df = (
    df
    .filter(F.col("event_type").isin(["enabled", "used"]))  # Only active usage events
    .groupBy("event_date", "feature_name")
    .agg(
        F.countDistinct("user_id").alias("daily_active_users"),  # DAU
        F.countDistinct("device_id").alias("daily_active_devices"),  # DAD
        F.count("*").alias("event_count"),  # Total event count
        F.countDistinct(F.when(F.col("event_type") == "enabled", F.col("user_id"))).alias("enabled_users"),
        F.countDistinct(F.when(F.col("event_type") == "used", F.col("user_id"))).alias("used_users")
    )
    .orderBy("event_date", "feature_name")
)

print(f"Writing adoption metrics to: {ADOPTION_TBL}")

(
    adoption_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("event_date")  # Partition by date for time-series queries
    .save(GOLD_ADOPTION_PATH)
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {ADOPTION_TBL}
    USING DELTA
    LOCATION '{GOLD_ADOPTION_PATH}'
""")

spark.sql(f"ALTER TABLE {ADOPTION_TBL} SET TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true)")

print(f"✓ Created {ADOPTION_TBL}: {adoption_df.count()} records")

# ============================================================================
# GOLD TABLE 2: Funnel Analysis (Exposed → Enabled → Used)
# ============================================================================
print("\n=== Creating Funnel Analysis ===")

# For each user-feature-day, determine if they hit each funnel stage
daily_user_flags = (
    df
    .groupBy("event_date", "feature_name", "user_id")
    .agg(
        F.max(F.when(F.col("event_type") == "exposed", 1).otherwise(0)).alias("exposed_flag"),
        F.max(F.when(F.col("event_type") == "enabled", 1).otherwise(0)).alias("enabled_flag"),
        F.max(F.when(F.col("event_type") == "used", 1).otherwise(0)).alias("used_flag")
    )
)

# Aggregate funnel metrics by date and feature
funnel_df = (
    daily_user_flags
    .groupBy("event_date", "feature_name")
    .agg(
        F.sum("exposed_flag").alias("exposed_users"),
        F.sum("enabled_flag").alias("enabled_users"),
        F.sum("used_flag").alias("used_users")
    )
    .withColumn(
        "enabled_rate", 
        F.when(F.col("exposed_users") > 0, F.col("enabled_users") / F.col("exposed_users")).otherwise(F.lit(None))
    )
    .withColumn(
        "used_rate", 
        F.when(F.col("enabled_users") > 0, F.col("used_users") / F.col("enabled_users")).otherwise(F.lit(None))
    )
    .withColumn(
        "exposed_to_used_rate",
        F.when(F.col("exposed_users") > 0, F.col("used_users") / F.col("exposed_users")).otherwise(F.lit(None))
    )
    .orderBy("event_date", "feature_name")
)

print(f"Writing funnel metrics to: {FUNNEL_TBL}")

(
    funnel_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("event_date")
    .save(GOLD_FUNNEL_PATH)
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {FUNNEL_TBL}
    USING DELTA
    LOCATION '{GOLD_FUNNEL_PATH}'
""")

spark.sql(f"ALTER TABLE {FUNNEL_TBL} SET TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true)")

print(f"✓ Created {FUNNEL_TBL}: {funnel_df.count()} records")

# ============================================================================
# GOLD TABLE 3: Retention Cohorts (Day-1 and Day-7 Retention)
# ============================================================================
print("\n=== Creating Retention Cohort Analysis ===")

# Define "cohort" as the first day a user enabled or used a feature
# Retention = user returns on cohort_date + N days

# Get all usage events (enabled or used)
usage_events = (
    df
    .filter(F.col("event_type").isin(["enabled", "used"]))
    .select("user_id", "feature_name", "event_date")
    .distinct()
)

# Calculate cohort date (first usage date per user-feature)
cohort_df = (
    usage_events
    .groupBy("user_id", "feature_name")
    .agg(F.min("event_date").alias("cohort_date"))
)

# Join usage events with cohorts to calculate day offsets
usage_with_cohort = (
    usage_events
    .join(cohort_df, on=["user_id", "feature_name"], how="inner")
    .withColumn("day_offset", F.datediff("event_date", "cohort_date"))
)

# Calculate retention metrics by cohort date and feature
retention_df = (
    usage_with_cohort
    .groupBy("feature_name", "cohort_date")
    .agg(
        F.countDistinct("user_id").alias("cohort_size"),  # Total users in cohort
        # Day-1 retention: users who used on cohort_date + 1 day
        F.countDistinct(F.when(F.col("day_offset") == 1, F.col("user_id"))).alias("retained_d1_users"),
        # Day-7 retention: users who used on cohort_date + 7 days
        F.countDistinct(F.when(F.col("day_offset") == 7, F.col("user_id"))).alias("retained_d7_users")
    )
    .withColumn(
        "retention_d1",
        F.when(F.col("cohort_size") > 0, F.col("retained_d1_users") / F.col("cohort_size")).otherwise(F.lit(None))
    )
    .withColumn(
        "retention_d7",
        F.when(F.col("cohort_size") > 0, F.col("retained_d7_users") / F.col("cohort_size")).otherwise(F.lit(None))
    )
    .orderBy("cohort_date", "feature_name")
)

print(f"Writing retention metrics to: {RETENTION_TBL}")

(
    retention_df.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("cohort_date")
    .save(GOLD_RETENTION_PATH)
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {RETENTION_TBL}
    USING DELTA
    LOCATION '{GOLD_RETENTION_PATH}'
""")

spark.sql(f"ALTER TABLE {RETENTION_TBL} SET TBLPROPERTIES (delta.autoOptimize.optimizeWrite = true)")

print(f"✓ Created {RETENTION_TBL}: {retention_df.count()} records")

# ============================================================================
# Display Sample Results
# ============================================================================
print("\n=== Sample Adoption Metrics ===")
display(adoption_df.orderBy(F.desc("event_date")).limit(20))

print("\n=== Sample Funnel Metrics ===")
display(funnel_df.orderBy(F.desc("event_date")).limit(20))

print("\n=== Sample Retention Cohorts ===")
display(retention_df.orderBy(F.desc("cohort_date")).limit(20))

print("\n" + "="*60)
print("✓ Gold layer tables created successfully:")
print(f"  - {ADOPTION_TBL}")
print(f"  - {FUNNEL_TBL}")
print(f"  - {RETENTION_TBL}")
print("="*60)
