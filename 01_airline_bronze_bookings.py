# Databricks notebook source
dbutils.widgets.text("landing_root", "", "ADLS airline folder")
landing_root = dbutils.widgets.get("landing_root").strip().rstrip("/")

if not landing_root:
    raise ValueError("Set the landing_root widget to your ADLS airline folder.")
bookings_initial = (
    spark.read
    .option("header", "true")
    .csv(f"{landing_root}/initial/bookings.csv")
)

print(f"Initial booking rows: {bookings_initial.count()}")
display(bookings_initial)

# COMMAND ----------

from pyspark.sql import functions as F

catalog = spark.sql("SELECT current_catalog()").first()[0]
bronze_schema = f"`{catalog}`.airline_bronze"
bronze_table = f"{bronze_schema}.bookings"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {bronze_schema}")

bookings_raw = bookings_initial.select(
    "*",
    F.col("_metadata.file_path").alias("_source_file"),
    F.current_timestamp().alias("_ingested_at"),
)
bookings_raw.createOrReplaceTempView("initial_bookings_raw")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {bronze_table}
    USING DELTA
    AS SELECT * FROM initial_bookings_raw
""")

print(f"Bronze booking rows: {spark.table(bronze_table).count()}")

# COMMAND ----------

incremental_bookings = (
    spark.read
    .option("header", "true")
    .csv(f"{landing_root}/incremental/batch_001/bookings.csv")
    .select(
        "*",
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )
)
incremental_bookings.createOrReplaceTempView("incremental_bookings_raw")

spark.sql(f"""
    MERGE INTO {bronze_table} AS target
    USING incremental_bookings_raw AS source
      ON target._source_file = source._source_file
     AND target.booking_id <=> source.booking_id
     AND target.source_updated_at <=> source.source_updated_at
    WHEN NOT MATCHED THEN INSERT *
""")

print(f"Bronze booking rows: {spark.table(bronze_table).count()}")

# COMMAND ----------

