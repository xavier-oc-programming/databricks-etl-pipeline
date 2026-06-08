# Databricks notebook source
# MAGIC %md
# MAGIC # Stage 3 — Transform
# MAGIC Derive business metrics and enriched columns from the clean Delta table.
# MAGIC
# MAGIC **Pipeline:** Clean Delta → Silver Delta (Unity Catalog managed table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

CATALOG = 'workspace'
SCHEMA = 'default'

PAYMENT_TYPE_MAP = {
    1: 'Credit card', 2: 'Cash',
    3: 'No charge', 4: 'Dispute',
    5: 'Unknown', 6: 'Voided trip'
}
RATE_CODE_MAP = {
    1: 'Standard', 2: 'JFK Airport',
    3: 'Newark', 4: 'Nassau/Westchester',
    5: 'Negotiated', 6: 'Group ride'
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read from clean Delta table

# COMMAND ----------

df_clean = spark.table(f'{CATALOG}.{SCHEMA}.nyctaxi_clean')

print(f"Rows in clean table: {df_clean.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add derived columns

# COMMAND ----------

from pyspark.sql.functions import hour, dayofweek, col, when, create_map, lit
from itertools import chain

payment_map_expr = create_map([lit(x) for x in chain(*PAYMENT_TYPE_MAP.items())])
rate_map_expr = create_map([lit(x) for x in chain(*RATE_CODE_MAP.items())])

df_transform = (
    df_clean
    .withColumn('hour_of_day', hour('tpep_pickup_datetime'))
    .withColumn('day_of_week', dayofweek('tpep_pickup_datetime'))  # 1=Sunday, 7=Saturday
    .withColumn('is_weekend', col('day_of_week').isin(1, 7))
    .withColumn('payment_type_label', payment_map_expr[col('payment_type').cast('int')])
    .withColumn('rate_code_label', rate_map_expr[col('RatecodeID').cast('int')])
    .withColumn(
        'speed_mph',
        col('trip_distance') / (col('trip_duration_minutes') / 60)
    )
    .withColumn(
        'tip_pct',
        when(col('fare_amount') > 0, col('tip_amount') / col('fare_amount') * 100)
        .otherwise(0.0)
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Filter out GPS errors (implausible speeds)

# COMMAND ----------

rows_before = df_transform.count()

df_transform = df_transform.filter(
    (col('speed_mph') > 0) & (col('speed_mph') <= 80)
)

rows_after = df_transform.count()
print(f"Rows before speed filter: {rows_before:,}")
print(f"Rows after speed filter:  {rows_after:,}")
print(f"Removed (GPS errors):     {rows_before - rows_after:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sample enriched data

# COMMAND ----------

df_transform.select(
    'hour_of_day', 'day_of_week', 'is_weekend',
    'payment_type_label', 'rate_code_label',
    'speed_mph', 'tip_pct'
).show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Silver Delta managed table

# COMMAND ----------

df_transform.write \
    .format('delta') \
    .mode('overwrite') \
    .option('overwriteSchema', 'true') \
    .saveAsTable(f'{CATALOG}.{SCHEMA}.nyctaxi_silver')

print(f"Silver table written: {CATALOG}.{SCHEMA}.nyctaxi_silver")

# COMMAND ----------

df_verify = spark.table(f'{CATALOG}.{SCHEMA}.nyctaxi_silver')
print(f"Verification — rows in Silver table: {df_verify.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 3 complete
# MAGIC
# MAGIC - **Input:** `workspace.default.nyctaxi_clean`
# MAGIC - **Output:** `workspace.default.nyctaxi_silver`
# MAGIC - **Added columns:** `hour_of_day`, `day_of_week`, `is_weekend`,
# MAGIC   `payment_type_label`, `rate_code_label`, `speed_mph`, `tip_pct`
# MAGIC - **Next:** Run `04_aggregate` to compute Gold layer metrics
