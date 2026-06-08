# Databricks notebook source
# MAGIC %md
# MAGIC # Stage 4 — Aggregate (Gold layer)
# MAGIC Compute business metrics from the Silver Delta table.
# MAGIC Write each aggregation as a Gold Delta table and print JSON for export.
# MAGIC
# MAGIC **Pipeline:** Silver Delta → Gold Delta tables + JSON output

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

import json

CATALOG = 'workspace'
SCHEMA = 'default'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read from Silver Delta table

# COMMAND ----------

from pyspark.sql.functions import count, avg, col, percentile_approx

df = spark.table(f'{CATALOG}.{SCHEMA}.nyctaxi_silver')

total_rows = df.count()
print(f"Silver table rows: {total_rows:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregation 1 — Hourly demand

# COMMAND ----------

hourly_demand = (
    df.groupBy('hour_of_day')
    .count()
    .orderBy('hour_of_day')
)

hourly_demand.show(24)

hourly_demand.write.format('delta').mode('overwrite').option('overwriteSchema', 'true') \
    .saveAsTable(f'{CATALOG}.{SCHEMA}.nyctaxi_gold_hourly_demand')

hourly_demand_data = [row.asDict() for row in hourly_demand.collect()]
print("=== hourly_demand.json ===")
print(json.dumps(hourly_demand_data))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregation 2 — Payment breakdown

# COMMAND ----------

payment_breakdown = (
    df.groupBy('payment_type_label')
    .agg(
        count('*').alias('trips'),
        avg('fare_amount').alias('avg_fare'),
        avg('tip_pct').alias('avg_tip_pct')
    )
    .orderBy('trips', ascending=False)
)

payment_breakdown.show()

payment_breakdown.write.format('delta').mode('overwrite').option('overwriteSchema', 'true') \
    .saveAsTable(f'{CATALOG}.{SCHEMA}.nyctaxi_gold_payment_breakdown')

payment_breakdown_data = [row.asDict() for row in payment_breakdown.collect()]
print("=== payment_breakdown.json ===")
print(json.dumps(payment_breakdown_data))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregation 3 — Airport trips (JFK and Newark)

# COMMAND ----------

airport_trips = (
    df.filter(col('RatecodeID').isin(2, 3))
    .groupBy('rate_code_label')
    .agg(
        count('*').alias('trips'),
        avg('fare_amount').alias('avg_fare'),
        avg('trip_distance').alias('avg_distance')
    )
    .orderBy('trips', ascending=False)
)

airport_trips.show()

airport_trips.write.format('delta').mode('overwrite').option('overwriteSchema', 'true') \
    .saveAsTable(f'{CATALOG}.{SCHEMA}.nyctaxi_gold_airport_trips')

airport_trips_data = [row.asDict() for row in airport_trips.collect()]
print("=== airport_trips.json ===")
print(json.dumps(airport_trips_data))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregation 4 — Daily summary

# COMMAND ----------

daily_summary = (
    df.groupBy('day_of_week', 'is_weekend')
    .agg(
        count('*').alias('trips'),
        avg('fare_amount').alias('avg_fare'),
        avg('trip_distance').alias('avg_distance'),
        avg('tip_pct').alias('avg_tip_pct')
    )
    .orderBy('day_of_week')
)

daily_summary.show()

daily_summary.write.format('delta').mode('overwrite').option('overwriteSchema', 'true') \
    .saveAsTable(f'{CATALOG}.{SCHEMA}.nyctaxi_gold_daily_summary')

daily_summary_data = [row.asDict() for row in daily_summary.collect()]
print("=== daily_summary.json ===")
print(json.dumps(daily_summary_data))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregation 5 — Top pickup zones

# COMMAND ----------

top_pickup_zones = (
    df.groupBy('PULocationID')
    .count()
    .orderBy('count', ascending=False)
    .limit(20)
)

top_pickup_zones.show(20)

top_pickup_zones.write.format('delta').mode('overwrite').option('overwriteSchema', 'true') \
    .saveAsTable(f'{CATALOG}.{SCHEMA}.nyctaxi_gold_top_pickup_zones')

top_pickup_zones_data = [row.asDict() for row in top_pickup_zones.collect()]
print("=== top_pickup_zones.json ===")
print(json.dumps(top_pickup_zones_data))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregation 6 — Speed by hour

# COMMAND ----------

speed_by_hour = (
    df.groupBy('hour_of_day')
    .agg(
        avg('speed_mph').alias('avg_speed'),
        percentile_approx('speed_mph', 0.5).alias('median_speed')
    )
    .orderBy('hour_of_day')
)

speed_by_hour.show(24)

speed_by_hour.write.format('delta').mode('overwrite').option('overwriteSchema', 'true') \
    .saveAsTable(f'{CATALOG}.{SCHEMA}.nyctaxi_gold_speed_by_hour')

speed_by_hour_data = [row.asDict() for row in speed_by_hour.collect()]
print("=== speed_by_hour.json ===")
print(json.dumps(speed_by_hour_data))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline summary

# COMMAND ----------

raw_count = spark.table(f'{CATALOG}.{SCHEMA}.nyctaxi_bronze').count()
clean_count = spark.table(f'{CATALOG}.{SCHEMA}.nyctaxi_clean').count()
retention_rate = round(clean_count / raw_count * 100, 1)

pipeline_summary = {
    "dataset": "NYC Yellow Taxi — December 2019",
    "rows_raw": raw_count,
    "rows_clean": clean_count,
    "retention_rate": retention_rate,
    "pipeline_stages": ["Bronze (raw)", "Silver (clean)", "Gold (aggregated)"],
    "delta_features_used": ["ACID transactions", "time travel", "schema enforcement", "OPTIMIZE"],
    "platform": "Databricks Free Edition",
    "key_findings": ["TBD — populate after reviewing aggregation results"]
}

print("=== pipeline_summary.json ===")
print(json.dumps(pipeline_summary, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 4 complete
# MAGIC
# MAGIC **Gold tables written to Unity Catalog:**
# MAGIC - `workspace.default.nyctaxi_gold_hourly_demand`
# MAGIC - `workspace.default.nyctaxi_gold_payment_breakdown`
# MAGIC - `workspace.default.nyctaxi_gold_airport_trips`
# MAGIC - `workspace.default.nyctaxi_gold_daily_summary`
# MAGIC - `workspace.default.nyctaxi_gold_top_pickup_zones`
# MAGIC - `workspace.default.nyctaxi_gold_speed_by_hour`
# MAGIC
# MAGIC **Next:** Copy each JSON block above into the matching file in `outputs/`
