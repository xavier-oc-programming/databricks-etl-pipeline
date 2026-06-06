# Databricks notebook source
# MAGIC %md
# MAGIC # Stage 2 — Clean
# MAGIC Apply data quality rules to the Bronze Delta table → Silver Delta table.
# MAGIC
# MAGIC **Pipeline:** Bronze Delta → Silver Delta (clean)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

DATABRICKS_DELTA_PATH = '/tmp/nyctaxi_delta'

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

bronze_path = DATABRICKS_DELTA_PATH + '/raw'
df_raw = spark.read.format('delta').load(bronze_path)

rows_before = df_raw.count()
print(f"Rows in Bronze layer: {rows_before:,}")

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
    # Drop rows with nulls in critical columns
    .dropna(subset=['fare_amount', 'trip_distance', 'passenger_count'])
    # Trip distance bounds
    .filter(col('trip_distance') >= MIN_TRIP_DISTANCE)
    .filter(col('trip_distance') <= MAX_TRIP_DISTANCE)
    # Fare bounds
    .filter(col('fare_amount') >= MIN_FARE_AMOUNT)
    .filter(col('fare_amount') <= MAX_FARE_AMOUNT)
    # Duration bounds
    .filter(col('trip_duration_minutes') >= MIN_TRIP_DURATION_MINUTES)
    .filter(col('trip_duration_minutes') <= MAX_TRIP_DURATION_MINUTES)
    # Passenger count bounds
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

from pyspark.sql.functions import sum as spark_sum, isnull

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
# MAGIC ## Write cleaned data as Delta table
# MAGIC
# MAGIC Writing each pipeline stage as a separate Delta table creates a reprocessable pipeline —
# MAGIC if the transform stage has a bug, we can re-run from the clean stage without re-ingesting
# MAGIC the raw data. This is the medallion architecture pattern:
# MAGIC Bronze (raw) → Silver (clean) → Gold (aggregated business metrics).

# COMMAND ----------

clean_path = DATABRICKS_DELTA_PATH + '/clean'

df_clean.write.format('delta').mode('overwrite').save(clean_path)

print(f"Clean Delta table written to: {clean_path}")

# COMMAND ----------

# Verify
df_verify = spark.read.format('delta').load(clean_path)
print(f"Verification — rows in clean Delta table: {df_verify.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 2 complete
# MAGIC
# MAGIC - **Input:** Bronze Delta at `/tmp/nyctaxi_delta/raw`
# MAGIC - **Output:** Clean Delta at `/tmp/nyctaxi_delta/clean`
# MAGIC - **Retention rate:** ~XX% (populated after run)
# MAGIC - **Next:** Run `03_transform.py` to derive business metrics
