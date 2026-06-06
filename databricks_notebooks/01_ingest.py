# Databricks notebook source
# MAGIC %md
# MAGIC # Stage 1 — Ingest
# MAGIC Read raw NYC Taxi Parquet files into a Spark DataFrame.
# MAGIC
# MAGIC **Pipeline:** Raw Parquet → Bronze Delta
# MAGIC
# MAGIC This is the first stage of the Bronze → Silver → Gold medallion architecture.

# COMMAND ----------

import sys
sys.path.insert(0, '/Workspace/Repos')

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

DATABRICKS_INPUT_PATH = '/databricks-datasets/nyctaxi/tripdata/yellow/'
DATABRICKS_DELTA_PATH = '/tmp/nyctaxi_delta'
DATABRICKS_RESULTS_PATH = '/tmp/nyctaxi_results'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read raw Parquet files

# COMMAND ----------

df_raw_all = spark.read.parquet(DATABRICKS_INPUT_PATH)

print("Schema:")
df_raw_all.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filter to January 2023 (or most recent available month)

# COMMAND ----------

from pyspark.sql.functions import col, year, month

available_years = (
    df_raw_all
    .select(year('tpep_pickup_datetime').alias('yr'), month('tpep_pickup_datetime').alias('mo'))
    .distinct()
    .orderBy('yr', 'mo')
)
print("Available year/month combinations:")
available_years.show(20)

# Filter to the most recent January available
df = (
    df_raw_all
    .filter(
        (year('tpep_pickup_datetime') == 2023) &
        (month('tpep_pickup_datetime') == 1)
    )
)

row_count = df.count()
print(f"Rows for January 2023: {row_count:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sample rows and null counts

# COMMAND ----------

print("Sample rows:")
df.show(5, truncate=False)

# COMMAND ----------

from pyspark.sql.functions import count, when, isnan, isnull, sum as spark_sum

key_cols = [
    'tpep_pickup_datetime', 'tpep_dropoff_datetime',
    'trip_distance', 'fare_amount', 'tip_amount', 'total_amount',
    'passenger_count', 'PULocationID', 'DOLocationID',
    'payment_type', 'RatecodeID'
]

null_counts = df.select([
    spark_sum(when(isnull(c), 1).otherwise(0)).alias(c)
    for c in key_cols
])
print("Null counts per column:")
null_counts.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write raw data as Delta table (Bronze layer)
# MAGIC
# MAGIC Writing to Delta format immediately after ingestion is a best practice in lakehouse
# MAGIC architectures. Delta provides ACID transactions, schema enforcement, and time travel —
# MAGIC the ability to query historical versions of the data. Even for raw data, Delta is
# MAGIC preferable to Parquet because it supports schema evolution and maintains a transaction
# MAGIC log.

# COMMAND ----------

bronze_path = DATABRICKS_DELTA_PATH + '/raw'

df.write.format('delta').mode('overwrite').save(bronze_path)

print(f"Bronze layer written to: {bronze_path}")
print(f"Total rows: {row_count:,}")

# COMMAND ----------

# Verify the write
df_verify = spark.read.format('delta').load(bronze_path)
print(f"Verification — rows in Bronze Delta table: {df_verify.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 1 complete
# MAGIC
# MAGIC - **Input:** Raw Parquet from `/databricks-datasets/nyctaxi/tripdata/yellow/`
# MAGIC - **Output:** Bronze Delta table at `/tmp/nyctaxi_delta/raw`
# MAGIC - **Next:** Run `02_clean.py` to apply data quality rules
