# Databricks notebook source
from pyspark.sql import functions as F

catalog = spark.sql("SELECT current_catalog()").first()[0]
bronze_bookings = spark.table(f"`{catalog}`.airline_bronze.bookings")

bookings_typed = bronze_bookings.select(
    "*",
    F.expr("try_cast(booking_ts AS TIMESTAMP)").alias("booking_timestamp"),
    F.expr("try_cast(travel_date AS DATE)").alias("travel_day"),
    F.expr("try_cast(source_updated_at AS TIMESTAMP)").alias("updated_timestamp"),
    F.expr("try_cast(fare_amount AS DECIMAL(12,2))").alias("fare_decimal"),
)

bookings_typed.printSchema()
print(f"Rows before validation: {bookings_typed.count()}")

# COMMAND ----------

def is_blank(column):
    return F.coalesce(F.trim(F.col(column)), F.lit("")) == ""

reject_reason = (
    F.when(
        is_blank("booking_id") | is_blank("passenger_id") | is_blank("flight_id"),
        "Missing booking, passenger, or flight ID",
    )
    .when(is_blank("source_batch_id"), "Missing source batch ID")
    .when(
        F.col("booking_timestamp").isNull()
        | F.col("travel_day").isNull()
        | F.col("updated_timestamp").isNull(),
        "Missing or invalid date or timestamp",
    )
    .when(
        F.col("fare_decimal").isNull() | (F.col("fare_decimal") < 0),
        "Missing, invalid, or negative fare",
    )
    .when(
        ~F.coalesce(F.col("currency"), F.lit("")).rlike("^[A-Z]{3}$"),
        "Invalid currency code format",
    )
    .when(
        ~F.coalesce(F.col("seat_class"), F.lit("")).isin(
            "ECONOMY", "PREMIUM_ECONOMY", "BUSINESS", "FIRST"
        ),
        "Invalid seat class",
    )
    .when(
        ~F.coalesce(F.col("booking_status"), F.lit("")).isin(
            "CONFIRMED", "CANCELLED", "FLOWN"
        ),
        "Invalid booking status",
    )
)

checked_bookings = bookings_typed.withColumn("reject_reason", reject_reason)
valid_bookings = checked_bookings.filter(F.col("reject_reason").isNull())
rejected_bookings = checked_bookings.filter(F.col("reject_reason").isNotNull())

print(f"Valid rows: {valid_bookings.count()}")
print(f"Rejected rows: {rejected_bookings.count()}")

# COMMAND ----------

silver_schema = f"`{catalog}`.airline_silver"
quarantine_table = f"{silver_schema}.bookings_quarantine"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {silver_schema}")
rejected_bookings.createOrReplaceTempView("booking_rejects")

spark.sql(f"""
    CREATE OR REPLACE TABLE {quarantine_table}
    USING DELTA
    AS SELECT * FROM booking_rejects
""")

print(f"Quarantined rows: {spark.table(quarantine_table).count()}")

# COMMAND ----------



# COMMAND ----------

from pyspark.sql.window import Window

booking_versions = Window.partitionBy("booking_id").orderBy(
    F.col("updated_timestamp").desc(),
    F.col("_source_file").desc(),
)

current_bookings = (
    valid_bookings
    .withColumn("_version_rank", F.row_number().over(booking_versions))
    .filter(F.col("_version_rank") == 1)
    .drop("_version_rank", "reject_reason")
)

print(f"Current bookings: {current_bookings.count()}")

display(
    current_bookings
    .filter(F.col("booking_id") == "B-3002")
    .select("booking_id", "fare_decimal", "currency", "source_batch_id")
)

# COMMAND ----------

silver_table = f"{silver_schema}.bookings"

current_bookings.select(
    "booking_id",
    "passenger_id",
    "flight_id",
    F.col("booking_timestamp").alias("booking_ts"),
    F.col("travel_day").alias("travel_date"),
    "seat_class",
    F.col("fare_decimal").alias("fare_amount"),
    "currency",
    "booking_status",
    F.col("updated_timestamp").alias("source_updated_at"),
    "source_batch_id",
    "_source_file",
    "_ingested_at",
).createOrReplaceTempView("current_bookings_typed")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {silver_table}
    USING DELTA
    AS SELECT * FROM current_bookings_typed WHERE FALSE
""")

spark.sql(f"""
    MERGE INTO {silver_table} AS target
    USING current_bookings_typed AS source
      ON target.booking_id = source.booking_id
    WHEN MATCHED AND (
        source.source_updated_at > target.source_updated_at
        OR (
            source.source_updated_at = target.source_updated_at
            AND source._source_file > target._source_file
        )
    ) THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")

saved_bookings = spark.table(silver_table)
print(f"Silver bookings: {saved_bookings.count()}")
display(
    saved_bookings.filter(F.col("booking_id") == "B-3002")
    .select("booking_id", "fare_amount", "currency", "source_batch_id")
)

# COMMAND ----------

