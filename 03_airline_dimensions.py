# Databricks notebook source
from pyspark.sql import functions as F

dbutils.widgets.text("landing_root", "", "ADLS airline folder")
landing_root = dbutils.widgets.get("landing_root").strip().rstrip("/")

if not landing_root:
    raise ValueError("Set the landing_root widget to your ADLS airline folder.")

batch_folders = ("initial", "incremental/batch_001")

def read_dimension(name):
    paths = [f"{landing_root}/{batch}/{name}.csv" for batch in batch_folders]
    return (
        spark.read.option("header", "true")
        .csv(paths)
        .select("*", F.col("_metadata.file_path").alias("_source_file"))
    )

airports_raw = read_dimension("airports")
flights_raw = read_dimension("flights")
passengers_raw = read_dimension("passengers")

print(f"Airport source rows: {airports_raw.count()}")
print(f"Flight source rows: {flights_raw.count()}")
print(f"Passenger source rows: {passengers_raw.count()}")

# COMMAND ----------

from pyspark.sql.window import Window

passenger_versions = (
    passengers_raw
    .withColumn("passenger_id", F.trim("passenger_id"))
    .withColumn("email", F.lower(F.trim("email")))
    .withColumn("country_code", F.upper(F.trim("country_code")))
    .withColumn("valid_from", F.expr("try_cast(source_updated_at AS TIMESTAMP)"))
    .filter((F.length("passenger_id") > 0) & F.col("valid_from").isNotNull())
    .withColumn(
        "_attribute_hash",
        F.sha2(F.to_json(F.struct("first_name", "last_name", "email", "country_code")), 256),
    )
)

same_version = Window.partitionBy("passenger_id", "valid_from").orderBy(
    F.col("_source_file").desc(), F.col("_attribute_hash").desc()
)
history_order = Window.partitionBy("passenger_id").orderBy("valid_from")

passenger_history = (
    passenger_versions
    .withColumn("_rank", F.row_number().over(same_version))
    .filter(F.col("_rank") == 1)
    .withColumn("_previous_hash", F.lag("_attribute_hash").over(history_order))
    .filter(~F.col("_attribute_hash").eqNullSafe(F.col("_previous_hash")))
    .withColumn("valid_to", F.lead("valid_from").over(history_order))
    .withColumn("is_current", F.col("valid_to").isNull())
    .withColumn(
        "passenger_sk",
        F.sha2(F.concat_ws("|", "passenger_id", F.expr("unix_micros(valid_from)")), 256),
    )
    .drop("_rank", "_attribute_hash", "_previous_hash")
)

display(
    passenger_history.filter(F.col("passenger_id") == "P-2002")
    .select("passenger_id", "country_code", "valid_from", "valid_to", "is_current")
    .orderBy("valid_from")
)

# COMMAND ----------

catalog = spark.sql("SELECT current_catalog()").first()[0]
silver_schema = f"`{catalog}`.airline_silver"

def latest_dimension(rows, business_key):
    version_order = Window.partitionBy(business_key).orderBy(
        F.col("source_updated_at").desc(),
        F.col("_source_file").desc(),
    )
    return (
        rows.withColumn("source_updated_at", F.expr("try_cast(source_updated_at AS TIMESTAMP)"))
        .filter(F.col(business_key).isNotNull() & F.col("source_updated_at").isNotNull())
        .withColumn("_rank", F.row_number().over(version_order))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )

airports_current = latest_dimension(airports_raw, "airport_id")
flights_current = (
    latest_dimension(flights_raw, "flight_id")
    .withColumn("scheduled_departure_ts", F.expr("try_cast(scheduled_departure_ts AS TIMESTAMP)"))
    .withColumn("scheduled_arrival_ts", F.expr("try_cast(scheduled_arrival_ts AS TIMESTAMP)"))
)

for table_name, rows in (
    ("airports", airports_current),
    ("flights", flights_current),
    ("passenger_history", passenger_history),
):
    rows.createOrReplaceTempView("dimension_to_save")
    target = f"{silver_schema}.{table_name}"
    spark.sql(f"""
        CREATE OR REPLACE TABLE {target}
        USING DELTA
        AS SELECT * FROM dimension_to_save
    """)
    print(f"{table_name}: {spark.table(target).count()}")

# COMMAND ----------

