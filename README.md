# Late-Arriving-Data


# Late Arriving Data Architecture in Azure Databricks

## 1. Project Overview

This project demonstrates how to handle **Late Arriving Data** in Azure Databricks using Delta Lake and the Medallion Architecture.

Late-arriving data occurs when records reach the data platform after their expected processing time or business transaction date.

The solution ensures data accuracy, consistency, historical corrections, and reliable reporting without creating duplicate records.

## 2. Technology Stack

- Azure Data Factory (ADF)
- Azure Data Lake Storage Gen2 (ADLS Gen2)
- Azure Databricks
- Apache Spark / PySpark
- Delta Lake
- Spark Structured Streaming
- Azure SQL Database
- Power BI

## 3. Architecture

```text
        Source Systems
       (SQL / APIs / CSV)
               |
               v
     Azure Data Factory
               |
               v
       ADLS Gen2 Storage
               |
               v
       BRONZE LAYER
       Raw Delta Tables
               |
               v
      SILVER LAYER
   Data Validation
   Deduplication
   Late Data Detection
   Delta MERGE / UPSERT
               |
               v
       GOLD LAYER
   Business Aggregations
   Historical Corrections
               |
               v
          Power BI
        Reporting
```

## 4. Business Scenario

Consider an insurance transaction pipeline.

| Transaction ID | Event Date | Arrival Date | Status |
|---|---|---|---|
| 101 | 2026-11-25 | 2026-11-26 | On Time |
| 102 | 2026-11-25 | 2026-11-28 | Late |
| 103 | 2026-11-26 | 2026-11-26 | On Time |
| 104 | 2026-11-25 | 2026-12-01 | Late |

Transaction 104 arrives several days after the expected processing date.

The pipeline identifies the late record and updates the corresponding Silver and Gold tables.

## 5. Late Data Identification

Maintain two important timestamps:

- `event_timestamp`: Actual business transaction time.
- `ingestion_timestamp`: Time when data arrives in Databricks.

### PySpark Implementation

```python
from pyspark.sql.functions import (
    col,
    current_timestamp,
    to_date
)

df = df.withColumn(
    "ingestion_timestamp",
    current_timestamp()
)

df = df.withColumn(
    "event_date",
    to_date(col("event_timestamp"))
)

# Identify late-arriving records
late_df = df.filter(
    col("event_date") <
    to_date(col("ingestion_timestamp"))
)
```

In production, use an agreed business SLA or arrival cutoff to identify late records accurately.

## 6. Handle Late Arriving Data Using Delta MERGE

Delta MERGE supports inserting new records and updating existing records.

### PySpark Implementation

```python
from delta.tables import DeltaTable

target_table = DeltaTable.forName(
    spark,
    "silver.transactions"
)

target_table.alias("target").merge(
    late_df.alias("source"),
    """
    target.transaction_id =
    source.transaction_id
    """
).whenMatchedUpdate(
    condition="""
    source.source_version >
    target.source_version
    """,
    set={
        "amount": "source.amount",
        "transaction_date": "source.transaction_date",
        "source_version": "source.source_version",
        "updated_at": "source.ingestion_timestamp"
    }
).whenNotMatchedInsertAll().execute()
```

### Benefits

- Avoid duplicate records.
- Update existing transactions.
- Insert missing transactions.
- Support historical corrections.
- Maintain data consistency.

## 7. Streaming Data Using Watermarking

Watermarking helps process out-of-order streaming events and manage state retention.

### PySpark Implementation

```python
from pyspark.sql.functions import (
    window,
    sum
)

stream_df = spark.readStream.table(
    "bronze.transactions"
)

result_df = (
    stream_df
    .withWatermark(
        "transaction_timestamp",
        "2 days"
    )
    .groupBy(
        window(
            "transaction_timestamp",
            "1 day"
        ),
        "customer_id"
    )
    .agg(
        sum("amount").alias("total_amount")
    )
)
```

A two-day watermark defines the tolerated lateness for the stateful aggregation.

**Important:** Records arriving beyond the watermark threshold are not guaranteed to be processed by stateful operations. Keep Bronze data for historical reconciliation and recovery.

## 8. Late Arriving Dimension Handling

Consider a scenario where a sales transaction arrives before its customer dimension record.

### Solution

1. Create an Unknown Customer record with surrogate key `-1`.
2. Load the transaction into the fact table using the Unknown Customer key.
3. When the actual customer dimension arrives, insert the correct dimension record.
4. Update the affected fact records with the correct surrogate key.
5. Apply SCD Type 2 logic if historical dimension changes need to be preserved.

## 9. Different Late Data Scenarios

| Scenario | Solution |
|---|---|
| Late arriving facts | Delta MERGE |
| Late arriving dimensions | SCD Type 1 / Type 2 |
| Out-of-order events | Watermarking |
| Duplicate records | Deduplication |
| Historical corrections | Partition reprocessing |
| Late CDC updates | Sequence-based CDC processing |

## 10. Error Handling and Data Quality

Implement the following production controls:

- Record count reconciliation.
- Duplicate detection.
- Schema validation.
- Null value validation.
- Source-to-target reconciliation.
- Audit logging.
- Failed record quarantine.
- Historical data reprocessing.
- Pipeline monitoring and alerting.

## 13. Repository Structure

```text
late-arriving-data-azure-databricks/
│
├── README.md
│
├── architecture/
│   └── architecture-diagram.png
│
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_late_data_detection.py
│   ├── 03_silver_delta_merge.py
│   ├── 04_streaming_watermark.py
│   ├── 05_late_dimension_handling.py
│   └── 06_gold_reconciliation.py
│
├── sample_data/
│   ├── transactions.csv
│   └── customers.csv
│
└── documentation/
    └── interview_questions.md
```

## 14. Conclusion

This project demonstrates a scalable approach to handling late-arriving data in Azure Databricks.

By combining Azure Data Factory, ADLS Gen2, PySpark, Delta Lake MERGE, watermarking, and Medallion Architecture, data engineers can build reliable pipelines that support delayed events, historical corrections, and accurate business reporting.

---

