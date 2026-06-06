# Databricks notebook source
# MAGIC %md
# MAGIC # Stage 4 — Aggregate (Gold layer)
# MAGIC Compute business metrics from the Silver Delta table.
# MAGIC Write each aggregation as a Gold Delta table and export as JSON.
# MAGIC
# MAGIC **Pipeline:** Silver Delta → Gold Delta tables + JSON exports

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

import os
import json

DATABRICKS_DELTA_PATH = '/tmp/nyctaxi_delta'
DATABRICKS_RESULTS_PATH = '/tmp/nyctaxi_results'

os.makedirs(DATABRICKS_RESULTS_PATH, exist_ok=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read from Silver Delta table

# COMMAND ----------

silver_path = DATABRICKS_DELTA_PATH + '/silver'
df = spark.read.format('delta').load(silver_path)

total_rows = df.count()
print(f"Silver layer rows: {total_rows:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Aggregation 1 — Hourly demand

# COMMAND ----------

from pyspark.sql.functions import count, avg, col, percentile_approx

hourly_demand = (
    df.groupBy('hour_of_day')
    .count()
    .orderBy('hour_of_day')
)

hourly_demand.show(24)

hourly_demand.write.format('delta').mode('overwrite').save(DATABRICKS_DELTA_PATH + '/gold/hourly_demand')

hourly_demand_json = [row.asDict() for row in hourly_demand.collect()]
with open(f'{DATABRICKS_RESULTS_PATH}/hourly_demand.json', 'w') as f:
    json.dump(hourly_demand_json, f)
print("Saved hourly_demand.json")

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

payment_breakdown.write.format('delta').mode('overwrite').save(DATABRICKS_DELTA_PATH + '/gold/payment_breakdown')

payment_breakdown_json = [row.asDict() for row in payment_breakdown.collect()]
with open(f'{DATABRICKS_RESULTS_PATH}/payment_breakdown.json', 'w') as f:
    json.dump(payment_breakdown_json, f)
print("Saved payment_breakdown.json")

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

airport_trips.write.format('delta').mode('overwrite').save(DATABRICKS_DELTA_PATH + '/gold/airport_trips')

airport_trips_json = [row.asDict() for row in airport_trips.collect()]
with open(f'{DATABRICKS_RESULTS_PATH}/airport_trips.json', 'w') as f:
    json.dump(airport_trips_json, f)
print("Saved airport_trips.json")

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

daily_summary.write.format('delta').mode('overwrite').save(DATABRICKS_DELTA_PATH + '/gold/daily_summary')

daily_summary_json = [row.asDict() for row in daily_summary.collect()]
with open(f'{DATABRICKS_RESULTS_PATH}/daily_summary.json', 'w') as f:
    json.dump(daily_summary_json, f)
print("Saved daily_summary.json")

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

top_pickup_zones.write.format('delta').mode('overwrite').save(DATABRICKS_DELTA_PATH + '/gold/top_pickup_zones')

top_pickup_zones_json = [row.asDict() for row in top_pickup_zones.collect()]
with open(f'{DATABRICKS_RESULTS_PATH}/top_pickup_zones.json', 'w') as f:
    json.dump(top_pickup_zones_json, f)
print("Saved top_pickup_zones.json")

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

speed_by_hour.write.format('delta').mode('overwrite').save(DATABRICKS_DELTA_PATH + '/gold/speed_by_hour')

speed_by_hour_json = [row.asDict() for row in speed_by_hour.collect()]
with open(f'{DATABRICKS_RESULTS_PATH}/speed_by_hour.json', 'w') as f:
    json.dump(speed_by_hour_json, f)
print("Saved speed_by_hour.json")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline summary

# COMMAND ----------

raw_count = spark.read.format('delta').load(DATABRICKS_DELTA_PATH + '/raw').count()
clean_count = spark.read.format('delta').load(DATABRICKS_DELTA_PATH + '/clean').count()
retention_rate = round(clean_count / raw_count * 100, 1)

pipeline_summary = {
    "dataset": "NYC Yellow Taxi — January 2023",
    "rows_raw": raw_count,
    "rows_clean": clean_count,
    "retention_rate": retention_rate,
    "pipeline_stages": ["Bronze (raw)", "Silver (clean)", "Gold (aggregated)"],
    "delta_features_used": ["ACID transactions", "time travel", "schema enforcement", "OPTIMIZE"],
    "platform": "Databricks Community Edition",
    "key_findings": [
        "TBD — populate after reviewing aggregation results"
    ]
}

with open(f'{DATABRICKS_RESULTS_PATH}/pipeline_summary.json', 'w') as f:
    json.dump(pipeline_summary, f, indent=2)

print("Pipeline summary:")
print(json.dumps(pipeline_summary, indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stage 4 complete
# MAGIC
# MAGIC Gold Delta tables written to `/tmp/nyctaxi_delta/gold/`
# MAGIC JSON exports written to `/tmp/nyctaxi_results/`
# MAGIC
# MAGIC **Next steps:**
# MAGIC 1. Run `delta_demo.py` to demonstrate Delta Lake features
# MAGIC 2. Download JSON files from `/tmp/nyctaxi_results/` and commit to `outputs/`
# MAGIC 3. Run `visualise.py` locally to generate plots
# MAGIC 4. Commit `outputs/` and `plots/` to GitHub
