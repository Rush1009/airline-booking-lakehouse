[![Airline Lakehouse CI](https://github.com/Rush1009/airline-booking-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Rush1009/airline-booking-lakehouse/actions/workflows/ci.yml)

![Azure](https://img.shields.io/badge/Azure-0078D4?logo=microsoftazure&logoColor=white)
![Data Factory](https://img.shields.io/badge/Azure-Data%20Factory-0078D4)
![Databricks](https://img.shields.io/badge/Azure-Databricks-FF3621)
![PySpark](https://img.shields.io/badge/PySpark-Spark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD8)

# Airline Booking Lakehouse on Azure

A portfolio data engineering project that processes synthetic airline bookings from ADLS Gen2 into Delta Lake. Azure Data Factory reads the source batch and triggers a four-task Azure Databricks job.

## Data flow

```mermaid
flowchart LR
    A[ADLS Gen2 batch CSVs] --> B[Azure Data Factory]
    B --> C[Databricks Lakeflow Job]
    C --> D[Bronze booking history]
    D --> E[Silver validation and Delta MERGE]
    E --> F[Gold booking fact and route KPIs]
    E --> Q[Rejected booking rows]
    A --> G[Airport, flight, and passenger dimensions]
    G --> F
```

## What the pipeline demonstrates

- **Bronze:** Keeps each booking version with its source file and ingestion timestamp. Replaying the incremental batch leaves the row count at eight.
- **Silver:** Parses dates and fares, records rejected rows, and uses Delta MERGE to maintain one current row per booking. Passenger history uses SCD Type 2.
- **Gold:** Joins bookings to the passenger version active at booking time and aggregates fares by route and currency.
- **Orchestration:** ADF uses managed identity to trigger the Databricks job after the source Lookup succeeds.

## Sample results

| Check | Result |
|---|---|
| Bronze booking rows | 8 |
| Current Silver bookings | 7 |
| Gold booking fact rows | 7 |
| Bookings missing dimension keys | 0 |
| Routes in the Gold report | 5 |
| Corrected fare for B-3002 | USD 1,190.00 |
| Passenger country at booking time for B-3002 | CA |

## Run the notebooks

1. Upload `data/airline` into an ADLS Gen2 container, preserving both batch folders.
2. Configure a Unity Catalog external location for the airline folder.
3. Import the four Python notebook exports into Databricks and select Serverless compute.
4. Set `landing_root` in the Bronze and Dimensions notebooks to `abfss://<container>@<storage-account>.dfs.core.windows.net/airline`.
5. Run the notebooks in order: Bronze → Silver bookings → Dimensions → Gold. For orchestration, create a Databricks job in the same order and configure an ADF Databricks Job activity to trigger it.

## Reference

The airline domain and incremental batch examples were inspired by [Ansh Lamba's Databricks end-to-end project](https://github.com/anshlambagit/AnshLambaYoutube/tree/main/Databricks%20End%20To%20End%20Project). This project uses its own synthetic sample data.
