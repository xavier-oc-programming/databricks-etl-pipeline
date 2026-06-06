# Databricks notebook source
# MAGIC %md
# MAGIC # Delta Lake Feature Demonstrations
# MAGIC
# MAGIC Run this notebook on Databricks after completing the four pipeline stages.
# MAGIC Demonstrates Delta Lake features that go beyond plain Parquet.

# COMMAND ----------

DATABRICKS_DELTA_PATH = '/tmp/nyctaxi_delta'


def demo_time_travel(spark, delta_path: str) -> None:
    """
    Demonstrate Delta Lake time travel — query historical versions.

    Time travel is one of Delta Lake's most powerful features for production
    pipelines. If a pipeline stage has a bug and overwrites clean data with
    incorrect results, you can instantly roll back:
      RESTORE TABLE delta.`/path` TO VERSION AS OF 0
    This is impossible with plain Parquet — writes are destructive.
    """
    print("=" * 60)
    print("DEMO: Time Travel")
    print("=" * 60)

    # Step 1: Read current version (version 0 — written by 02_clean.py)
    clean_path = delta_path + '/clean'
    df_v0 = spark.read.format('delta').load(clean_path)
    v0_count = df_v0.count()
    print(f"Version 0 — all clean trips: {v0_count:,} rows")

    # Step 2: Overwrite with a filtered version (credit card trips only)
    df_credit_card = df_v0.filter(df_v0.payment_type == 1)
    df_credit_card.write.format('delta').mode('overwrite').save(clean_path)
    v1_count = df_credit_card.count()
    print(f"Version 1 — credit card only: {v1_count:,} rows (overwritten)")

    # Step 3: Query the previous version using time travel
    df_original = (
        spark.read
        .format('delta')
        .option('versionAsOf', 0)
        .load(clean_path)
    )
    recovered_count = df_original.count()
    print(f"\nTime travel recovery — version 0: {recovered_count:,} rows")
    print(f"Original data fully accessible despite overwrite.")
    print(f"\nTo restore permanently:")
    print(f"  RESTORE TABLE delta.`{clean_path}` TO VERSION AS OF 0")

    # Restore version 0 for subsequent demos
    df_original.write.format('delta').mode('overwrite').save(clean_path)
    print(f"\nRestored version 0 for pipeline consistency.")


def demo_schema_enforcement(spark, delta_path: str) -> None:
    """
    Demonstrate Delta Lake schema enforcement.

    Schema enforcement prevents data quality issues from silently propagating
    through a pipeline. In a legacy data warehouse, a source system changing
    a column type would corrupt downstream tables without warning. Delta's
    schema enforcement catches this immediately.
    """
    print("=" * 60)
    print("DEMO: Schema Enforcement")
    print("=" * 60)

    clean_path = delta_path + '/clean'
    df_existing = spark.read.format('delta').load(clean_path)

    # Step 1: Attempt to write a DataFrame with an extra column
    from pyspark.sql.functions import lit
    df_with_extra_col = df_existing.withColumn('source_system', lit('legacy_warehouse'))

    print("Attempting to write DataFrame with extra column 'source_system'...")
    try:
        df_with_extra_col.write.format('delta').mode('append').save(clean_path)
        print("Write succeeded (unexpected).")
    except Exception as e:
        print(f"Schema mismatch rejected: {type(e).__name__}")
        print("Delta enforced the existing schema — extra column rejected.")

    # Step 2: Allow schema evolution with mergeSchema
    print("\nUsing mergeSchema=True to allow schema evolution...")
    df_with_extra_col.write \
        .format('delta') \
        .mode('append') \
        .option('mergeSchema', 'true') \
        .save(clean_path)
    print("Schema evolution succeeded — 'source_system' column added.")

    df_evolved = spark.read.format('delta').load(clean_path)
    print(f"New column count: {len(df_evolved.columns)}")
    print("Use mergeSchema=True when adding columns is intentional.")
    print("Use default enforcement (no option) to catch accidental schema changes.")


def demo_optimize(spark, delta_path: str) -> None:
    """
    Demonstrate Delta Lake OPTIMIZE and ZORDER.

    Small file accumulation is a common performance problem in data lakes —
    each append creates new small Parquet files. OPTIMIZE compacts them into
    larger files. ZORDER co-locates related data within files so queries on
    the ZORDER columns read fewer files — this is called data skipping.
    """
    print("=" * 60)
    print("DEMO: OPTIMIZE and ZORDER")
    print("=" * 60)

    silver_path = delta_path + '/silver'

    # Step 1: Show file count before OPTIMIZE
    files_before = spark.sql(f"DESCRIBE DETAIL delta.`{silver_path}`")
    num_files_before = files_before.select('numFiles').collect()[0][0]
    print(f"Files before OPTIMIZE: {num_files_before}")

    # Step 2: Run OPTIMIZE with ZORDER on hour_of_day
    # hour_of_day is used in most analytical queries — co-locating by hour
    # means queries like "trips in rush hour" scan far fewer files.
    spark.sql(f"OPTIMIZE delta.`{silver_path}` ZORDER BY (hour_of_day)")
    print("OPTIMIZE ZORDER BY (hour_of_day) complete.")

    # Step 3: Show file count after OPTIMIZE
    files_after = spark.sql(f"DESCRIBE DETAIL delta.`{silver_path}`")
    num_files_after = files_after.select('numFiles').collect()[0][0]
    print(f"Files after OPTIMIZE:  {num_files_after}")
    print(f"Files compacted:       {num_files_before - num_files_after}")
    print("\nZORDER ensures queries filtering on hour_of_day read fewer files.")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Run all demonstrations

# COMMAND ----------

demo_time_travel(spark, DATABRICKS_DELTA_PATH)

# COMMAND ----------

demo_schema_enforcement(spark, DATABRICKS_DELTA_PATH)

# COMMAND ----------

demo_optimize(spark, DATABRICKS_DELTA_PATH)
