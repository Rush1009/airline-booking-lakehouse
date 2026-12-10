# Databricks notebook source
catalog = spark.sql("SELECT current_catalog()").first()[0]
silver = f"`{catalog}`.airline_silver"

fact_candidate = spark.sql(f"""
    SELECT
        b.booking_id,
        b.booking_ts,
        b.travel_date,
        p.passenger_sk,
        f.flight_id,
        o.airport_id AS origin_airport_id,
        d.airport_id AS destination_airport_id,
        b.seat_class,
        b.booking_status,
        b.currency,
        b.fare_amount,
        p.country_code AS passenger_country_at_booking
    FROM {silver}.bookings AS b
    LEFT JOIN {silver}.passenger_history AS p
        ON b.passenger_id = p.passenger_id
       AND b.booking_ts >= p.valid_from
       AND (b.booking_ts < p.valid_to OR p.valid_to IS NULL)
    LEFT JOIN {silver}.flights AS f ON b.flight_id = f.flight_id
    LEFT JOIN {silver}.airports AS o ON f.origin_airport_id = o.airport_id
    LEFT JOIN {silver}.airports AS d ON f.destination_airport_id = d.airport_id
""")

fact_candidate.createOrReplaceTempView("fact_bookings_candidate")

display(spark.sql("""
    SELECT
        COUNT(*) AS fact_rows,
        COUNT(DISTINCT booking_id) AS distinct_bookings,
        COUNT_IF(passenger_sk IS NULL OR flight_id IS NULL
                 OR origin_airport_id IS NULL OR destination_airport_id IS NULL)
            AS missing_dimension_rows
    FROM fact_bookings_candidate
"""))

display(
    fact_candidate.filter("booking_id = 'B-3002'")
    .select("booking_id", "fare_amount", "currency", "passenger_country_at_booking")
)

# COMMAND ----------

quality = spark.sql("""
    SELECT COUNT(*) AS row_count,
           COUNT(DISTINCT booking_id) AS unique_bookings,
           COUNT_IF(passenger_sk IS NULL OR flight_id IS NULL
                    OR origin_airport_id IS NULL OR destination_airport_id IS NULL)
               AS missing_dimensions
    FROM fact_bookings_candidate
""").first()

if quality.row_count != quality.unique_bookings or quality.missing_dimensions:
    raise ValueError(f"Gold booking checks failed: {quality}")

gold = f"`{catalog}`.airline_gold"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {gold}")

fact_candidate.drop("passenger_country_at_booking").createOrReplaceTempView(
    "fact_bookings_to_save"
)
spark.sql(f"""
    CREATE OR REPLACE TABLE {gold}.fact_bookings
    USING DELTA
    AS SELECT * FROM fact_bookings_to_save
""")

dimensions = {
    "dim_airport": f"SELECT airport_id, airport_name, city, country_code FROM {silver}.airports",
    "dim_flight": f"SELECT flight_id, flight_number, flight_status FROM {silver}.flights",
    "dim_passenger": f"""
        SELECT passenger_sk, country_code, valid_from, valid_to, is_current
        FROM {silver}.passenger_history
    """,
}

for view_name, query in dimensions.items():
    spark.sql(f"CREATE OR REPLACE VIEW {gold}.{view_name} AS {query}")

print(f"Gold fact rows: {spark.table(f'{gold}.fact_bookings').count()}")

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE VIEW {gold}.route_booking_kpis AS
    SELECT
        b.origin_airport_id,
        o.city AS origin_city,
        b.destination_airport_id,
        d.city AS destination_city,
        b.currency,
        COUNT(*) AS booking_count,
        SUM(b.fare_amount) AS total_fare_amount
    FROM {gold}.fact_bookings AS b
    JOIN {gold}.dim_airport AS o ON b.origin_airport_id = o.airport_id
    JOIN {gold}.dim_airport AS d ON b.destination_airport_id = d.airport_id
    GROUP BY
        b.origin_airport_id, o.city,
        b.destination_airport_id, d.city,
        b.currency
""")

display(spark.sql(f"""
    SELECT * FROM {gold}.route_booking_kpis
    ORDER BY currency, total_fare_amount DESC
"""))

# COMMAND ----------

