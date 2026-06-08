# Databricks notebook source
# MAGIC %md
# MAGIC # Stage 1 — Ingest
# MAGIC Read raw NYC Taxi CSV files into a Spark DataFrame.
# MAGIC
# MAGIC **Pipeline:** Raw CSV → Bronze Delta (Unity Catalog managed table)
# MAGIC
# MAGIC This is the first stage of the Bronze → Silver → Gold medallion architecture.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

DATABRICKS_INPUT_PATH = '/databricks-datasets/nyctaxi/tripdata/yellow/'
CATALOG = 'workspace'
SCHEMA = 'default'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read raw CSV file (December 2019 — most recent month in Databricks sample dataset)
# MAGIC
# MAGIC The Databricks sample dataset contains CSV.gz files, not Parquet.
# MAGIC We read December 2019 directly — the most recent month available.

# COMMAND ----------

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(DATABRICKS_INPUT_PATH + 'yellow_tripdata_2019-12.csv.gz')
)

print("Schema:")
df.printSchema()

row_count = df.count()
print(f"\nRows for December 2019: {row_count:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sample rows and null counts

# COMMAND ----------

print("Sample rows:")
df.show(5)

# COMMAND ----------

from pyspark.sql.functions import when, isnull, sum as spark_sum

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
# MAGIC ## Write raw data as Bronze Delta managed table
# MAGIC
# MAGIC Writing to Delta format immediately after ingestion is a best practice in lakehouse
# MAGIC architectures. Delta provides ACID transactions, schema enforcement, and time travel —
# MAGIC the ability to query historical versions of the data. Even for raw data, Delta is
# MAGIC preferable to Parquet because it supports schema evolution and maintains a transaction log.

# COMMAND ----------

df.write \
    .format('delta') \
    .mode('overwrite') \
    .option('overwriteSchema', 'true') \
    .saveAsTable(f'{CATALOG}.{SCHEMA}.nyctaxi_bronze')

print(f"Bronze table written: {CATALOG}.{SCHEMA}.nyctaxi_bronze")
print(f"Total rows: {row_count:,}")

# COMMAND ----------

# Verify
df_verify = spark.table(f'{CATALOG}.{SCHEMA}.nyctaxi_bronze')
print(f"Verification — rows in Bronze table: {df_verify.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 1 complete
# MAGIC
# MAGIC - **Input:** CSV from `/databricks-datasets/nyctaxi/tripdata/yellow/yellow_tripdata_2019-12.csv.gz`
# MAGIC - **Output:** `workspace.default.nyctaxi_bronze` (Unity Catalog managed Delta table)
# MAGIC - **Dataset:** NYC Yellow Taxi — December 2019
# MAGIC - **Next:** Run `02_clean` to apply data quality rules
