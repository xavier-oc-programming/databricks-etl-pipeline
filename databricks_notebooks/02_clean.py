# Databricks notebook source
# MAGIC %md
# MAGIC # Stage 2 — Clean
# MAGIC Apply data quality rules to the Bronze Delta table.
# MAGIC
# MAGIC **Pipeline:** Bronze Delta → Clean Delta (Unity Catalog managed table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

CATALOG = 'workspace'
SCHEMA = 'default'

MIN_TRIP_DISTANCE = 0.1
MAX_TRIP_DISTANCE = 100.0
MIN_FARE_AMOUNT = 2.50
MAX_FARE_AMOUNT = 500.0
MIN_TRIP_DURATION_MINUTES = 1
MAX_TRIP_DURATION_MINUTES = 180
MIN_PASSENGER_COUNT = 1
MAX_PASSENGER_COUNT = 6

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read from Bronze Delta table

# COMMAND ----------

df_raw = spark.table(f'{CATALOG}.{SCHEMA}.nyctaxi_bronze')

rows_before = df_raw.count()
print(f"Rows in Bronze table: {rows_before:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add trip_duration_minutes column

# COMMAND ----------

from pyspark.sql.functions import unix_timestamp, col, when, isnull

df_with_duration = df_raw.withColumn(
    'trip_duration_minutes',
    (unix_timestamp('tpep_dropoff_datetime') - unix_timestamp('tpep_pickup_datetime')) / 60
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Apply cleaning filters

# COMMAND ----------

df_clean = (
    df_with_duration
    .dropna(subset=['fare_amount', 'trip_distance', 'passenger_count'])
    .filter(col('trip_distance') >= MIN_TRIP_DISTANCE)
    .filter(col('trip_distance') <= MAX_TRIP_DISTANCE)
    .filter(col('fare_amount') >= MIN_FARE_AMOUNT)
    .filter(col('fare_amount') <= MAX_FARE_AMOUNT)
    .filter(col('trip_duration_minutes') >= MIN_TRIP_DURATION_MINUTES)
    .filter(col('trip_duration_minutes') <= MAX_TRIP_DURATION_MINUTES)
    .filter(col('passenger_count') >= MIN_PASSENGER_COUNT)
    .filter(col('passenger_count') <= MAX_PASSENGER_COUNT)
)

rows_after = df_clean.count()
retention_rate = rows_after / rows_before * 100

print(f"Rows before cleaning: {rows_before:,}")
print(f"Rows after cleaning:  {rows_after:,}")
print(f"Rows dropped:         {rows_before - rows_after:,}")
print(f"Retention rate:       {retention_rate:.1f}%")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Null summary after cleaning

# COMMAND ----------

from pyspark.sql.functions import sum as spark_sum

key_cols = [
    'tpep_pickup_datetime', 'tpep_dropoff_datetime',
    'trip_distance', 'fare_amount', 'tip_amount',
    'passenger_count', 'trip_duration_minutes'
]

null_counts = df_clean.select([
    spark_sum(when(isnull(c), 1).otherwise(0)).alias(c)
    for c in key_cols
])
print("Null counts after cleaning:")
null_counts.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write cleaned data as Delta managed table
# MAGIC
# MAGIC Writing each pipeline stage as a separate Delta table creates a reprocessable pipeline —
# MAGIC if the transform stage has a bug, we can re-run from the clean stage without re-ingesting
# MAGIC the raw data. This is the medallion architecture pattern:
# MAGIC Bronze (raw) → Silver (clean) → Gold (aggregated business metrics).

# COMMAND ----------

df_clean.write \
    .format('delta') \
    .mode('overwrite') \
    .option('overwriteSchema', 'true') \
    .saveAsTable(f'{CATALOG}.{SCHEMA}.nyctaxi_clean')

print(f"Clean table written: {CATALOG}.{SCHEMA}.nyctaxi_clean")

# COMMAND ----------

df_verify = spark.table(f'{CATALOG}.{SCHEMA}.nyctaxi_clean')
print(f"Verification — rows in clean table: {df_verify.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 2 complete
# MAGIC
# MAGIC - **Input:** `workspace.default.nyctaxi_bronze`
# MAGIC - **Output:** `workspace.default.nyctaxi_clean`
# MAGIC - **Next:** Run `03_transform` to derive business metrics
