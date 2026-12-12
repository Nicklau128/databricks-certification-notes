# Chapter 3: Building Data Pipelines with Spark Declarative Pipelines

**Table of Contents**

- [3.1 Lakeflow and Spark Declarative Pipelines](#31-lakeflow-and-spark-declarative-pipelines)
- [3.2 Reliable Pipeline Challenges](#32-reliable-pipeline-challenges)
- [3.3 SDP Benefits](#33-sdp-benefits)
- [3.4 Incremental Processing](#34-incremental-processing)
- [3.5 Creating and Managing Pipelines](#35-creating-and-managing-pipelines)
  - [3.5.1 Pipeline Creation](#351-pipeline-creation)
  - [3.5.2 Pipeline Configuration](#352-pipeline-configuration)
- [3.6 Datasets Supported by SDP](#36-datasets-supported-by-sdp)
  - [3.6.1 Streaming Tables](#361-streaming-tables)
  - [3.6.2 Materialized Views](#362-materialized-views)
  - [3.6.3 Views](#363-views)
- [3.7 Dependency Resolution](#37-dependency-resolution)
- [3.8 SDP UI](#38-sdp-ui)
  - [3.8.1 Compute Settings](#381-compute-settings)
  - [3.8.2 Code Assets](#382-code-assets)
  - [3.8.3 Configuration](#383-configuration)
  - [3.8.4 Budget](#384-budget)
- [3.9 Data Quality](#39-data-quality)
  - [3.9.1 Expectations](#391-expectations)
  - [3.9.2 Violation Actions](#392-violation-actions)
- [3.10 Streaming Joins](#310-streaming-joins)
  - [3.10.1 Stream-Snapshot Join](#3101-stream-snapshot-join)
  - [3.10.2 Joining Stream Tables with a Materialized View](#3102-joining-stream-tables-with-a-materialized-view)
  - [3.10.3 Stream-Stream Join](#3103-stream-stream-join)
- [3.11 Pipeline Scheduling and Monitoring](#311-pipeline-scheduling-and-monitoring)
  - [3.11.1 Scheduling](#3111-scheduling)
  - [3.11.2 Notifications](#3112-notifications)
  - [3.11.3 Event Log](#3113-event-log)
- [3.12 Deploying Pipelines to Production](#312-deploying-pipelines-to-production)
  - [3.12.1 Example: Joining Bronze Orders with Bronze Status](#3121-example-joining-bronze-orders-with-bronze-status)
  - [3.12.2 Running a Pipeline](#3122-running-a-pipeline)
  - [3.12.3 Event Log Querying](#3123-event-log-querying)
- [3.13 Change Data Capture](#313-change-data-capture)
  - [3.13.1 SCD Type 1](#3131-scd-type-1)
  - [3.13.2 SCD Type 2](#3132-scd-type-2)
  - [3.13.3 SDP Auto CDC](#3133-sdp-auto-cdc)

## 3.1 Lakeflow and Spark Declarative Pipelines

Alongside Lakeflow Connect and Jobs, **Spark Declarative Pipelines** is a key component of Lakeflow. It is a framework for building batch and streaming pipelines with SQL or Python.

## 3.2 Reliable Pipeline Challenges

Reliable pipelines face challenges such as:

- Labor intensity: locate the data and handle requests from different stakeholders.
- Operational complexity: manual backfills, dependencies, checkpoints, retries, version control, and infrastructure.
- Siloed batch and streaming workloads.

**Spark Declarative Pipelines** shifts focus entirely to transformation logic.

## 3.3 SDP Benefits

1. **Simple pipeline authoring:** Define ingestion in SQL or Python. Lakeflow manages orchestration logic, built-in error handling, and dependency management.
2. **Intelligent transformation:** Automatic scaling and automatic recovery from failures.
3. **Unified batch and streaming:** One platform handles both, adapts and optimizes performance and cost, and uses the same code for both modes.
4. **Automated operations:** Out-of-the-box best-practice pipelines automate dependency management and data quality rules.

## 3.4 Incremental Processing

In incremental processing, **Auto Loader** uses checkpoints to track what data has already been ingested, so only new data is processed.

**Materialized views** can be incremental or full refresh, for example in the gold layer.

## 3.5 Creating and Managing Pipelines

### 3.5.1 Pipeline Creation

SDPs can be created from the Workspace menu by selecting **Create ETL pipeline**, or from **Create ETL pipeline** in the Jobs & Pipelines menu. Scripts live under transformation folders.

### 3.5.2 Pipeline Configuration

From the UI, a schedule can be specified, team members can be added, and compute mode can be selected.

Performance and pipeline graphs are visible from the UI **result terminal**.

## 3.6 Datasets Supported by SDP

The syntax difference from Delta Live Tables is dropping the `LIVE` keyword in DDLs.

### 3.6.1 Streaming Tables

**Streaming tables** support both streaming and incremental processing and only process data as new data arrives.

For streaming, use `FROM STREAM read_files()` to enable incremental streaming with checkpoints. Auto Loader automatically tracks new files, guaranteeing file names are read once only.

```sql
CREATE OR REFRESH STREAMING TABLE orders_bronze AS
SELECT
    *,
    current_timestamp() AS process_time,
    _metadata.file_name AS source_file
FROM STREAM read_files(
    "{{ source_path }}/orders",
    format => 'JSON'
); -- Downstream silver streaming tables can also directly stream from bronze
```

### 3.6.2 Materialized Views

Queries for **materialized views** are recalculated as required to return accurate results for the current state and are automatically updated by the pipeline.

Incremental refresh is available as opposed to full refresh, driven by a cost-based optimizer on Serverless. Materialized views are useful for pre-computing slow or frequently used queries.

```sql
CREATE OR REFRESH MATERIALIZED VIEW gold_orders_by_date AS
SELECT
    date(order_timestamp) AS order_date,
    count(*) AS daily_count
FROM orders_silver
GROUP BY 1;
```

### 3.6.3 Views

**Views** are virtual tables with no physical data.

- **Temporary views** exist only during the runtime of the pipeline and are not registered in Unity Catalog.
- **Views** are stored in Unity Catalog.
- Views cannot have streaming queries.
- Views cannot be the source for a streaming pipeline.

```sql
CREATE VIEW orders_active_view AS
SELECT * FROM orders_silver;
```

## 3.7 Dependency Resolution

The powerful feature of SDP is that it resolves dependencies automatically, managing the execution order of tables and views referenced across DDLs.

## 3.8 SDP UI

The SDP UI has a **Multi-File editor** to view pipeline assets, SQL and Python scripts, DAG graphs, run results, and execution insights.

Pipeline settings can be directly edited in one place, configuring compute, code assets, and parameters.

### 3.8.1 Compute Settings

| Compute option | Characteristics |
|---|---|
| **Serverless** | Recommended; supports incremental materialized view refresh and a cost-based optimizer. |
| **Classic fixed-size cluster** | Requires permission control; can still autoscale based on workload. |

### 3.8.2 Code Assets

Code assets specify the locations of pipeline source code:

- **Pipeline Root Folder:** Set to include all files in that path.
- **Source Code:** Specify individual subfolders to include, such as SQL files, Python files, and notebooks.

### 3.8.3 Configuration

Use key-value pairs to parameterize code, enabling common parameters across files for easy updating. Reference configuration values with `"${PARAM}"`.

### 3.8.4 Budget

Use cost limits and controls.

## 3.9 Data Quality

### 3.9.1 Expectations

**Expectations** are data quality rules in SDP:

```sql
CONSTRAINT constraint_name EXPECT (column_condition) ON VIOLATION action;
```

### 3.9.2 Violation Actions

| Action | Behavior |
|---|---|
| `WARN` | The default action. Sends logs, but invalid results are still written to the target. |
| `DROP` | Drops invalid rows, logs the number of rows dropped, and continues processing. A quarantine table can also be created to store dropped rows. |
| `FAIL` | Causes failure of a single flow without affecting other flows. Manual intervention is required to resolve the failure. |

The pipeline DAG graph displays the total rows processed, dropped, and received warning.

```sql
CREATE OR REFRESH STREAMING TABLE orders_silver
(
    CONSTRAINT valid_notifications EXPECT (notifications IN ('Y', 'N')), -- By default, WARN
    CONSTRAINT valid_date EXPECT (order_timestamp > '2021-01-01') ON VIOLATION FAIL UPDATE,
    CONSTRAINT valid_id EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW
)
AS (DQL ...);
```

> **Note:** Any materialized view that uses expectations is always fully refreshed on pipeline runs.

## 3.10 Streaming Joins

### 3.10.1 Stream-Snapshot Join

A **stream-snapshot join** incrementally joins a streaming table to a static table, creating a streaming table.

Every new record in the streaming table is matched against the whole static table, while old records are not reprocessed. This is useful for enriching fact stream tables with information from static dimension tables.

### 3.10.2 Joining Stream Tables with a Materialized View

Join two streaming tables every time the pipeline is run, producing a materialized view to efficiently handle both streams and keep results current.

By default, the materialized view processes all historical and new rows. Depending on configuration, the materialized view can incrementally refresh as new data arrives. This is useful when both tables update dynamically.

### 3.10.3 Stream-Stream Join

A **stream-stream join** incrementally joins two streaming tables without processing past data, making use of watermarking and windowing logic.

This is useful for detecting the latest relationships between events happening close together in time, for example, clickstream data and real-time ad impressions. The output is also a streaming table.

## 3.11 Pipeline Scheduling and Monitoring

### 3.11.1 Scheduling

Scheduling can be recurring from minutes to continuous. The pipeline refreshes the tables using data available at the start of execution, stopping once updates are done.

For streaming workloads, continuous mode is available. The system monitors dependencies and only updates when source data changes, which is best for freshness and responsiveness.

### 3.11.2 Notifications

Notifications can be configured to fire on **Start**, **Success**, and **Failure**. Any combination of the three can be chosen.

### 3.11.3 Event Log

The recommended approach is to publish logs to the metastore as a Unity Catalog table.

By default, the logs are written to a hidden Unity Catalog table in the pipeline's default catalog and schema. Logs track:

- Timestamp and action.
- Progress, such as rows processed and stages completed.
- Data lineage.
- Data quality checks, such as the results of expectation pass/fail statistics.

```sql
SELECT
    id,
    event_type,
    details:flow_progress,
    details:user_action
FROM sdp.event_log; -- details is a JSON string
```

## 3.12 Deploying Pipelines to Production

### 3.12.1 Example: Joining Bronze Orders with Bronze Status

In a Python cell, create a declarative pipeline:

```python
create_declarative_pipeline(
    pipeline_name=f"pipeline_{my_catalog}",
    root_path_folder_name="notebook name",
    catalog_name=my_catalog,
    schema_name="default",
    source_folder_names=["orders", "status"],
    configuration={"source": source_volume_path},
)  # An SDP will be generated
```

Under the SDP folders, each asset has a folder, such as `orders` and `status`. Under `status`, write the SQL logic in the pipeline SQL file.

```sql
CREATE OR REFRESH STREAMING TABLE sdp_bronze.status_bronze
COMMENT "Ingest raw JSON status files from S3"
TBLPROPERTIES (
    "quality" = "bronze", -- Tags
    "pipelines.reset.allowed" = false -- Prevent full table refresh on bronze
)
AS (DQL from source ...);
```

```sql
CREATE OR REFRESH STREAMING TABLE sdp_silver.status_silver
(
    CONSTRAINT valid_timestamp EXPECT (order_status_timestamp > "2021-12-25")
    ON VIOLATION DROP ROW
)
COMMENT "Order with each status and timestamp"
TBLPROPERTIES ("quality" = "silver")
AS (DQL from bronze ...);
```

```sql
CREATE OR REFRESH MATERIALIZED VIEW sdp_gold.full_order_info_gold
COMMENT "Join orders and status silver"
TBLPROPERTIES ("quality" = "gold")
AS (DQL from join source ...);
```

### 3.12.2 Running a Pipeline

To run a pipeline, navigate to the button on the UI, which has these options:

- **Run with full table refresh**
- **Dry run**
- **Run now with different settings**: compute, environment, configuration, and notifications

### 3.12.3 Event Log Querying

```sql
CREATE OR REPLACE TEMPORARY VIEW dq_source_vw AS
SELECT
    explode(
        from_json(
            details:flow_progress:data_quality_expectations,
            "array<struct<name:string ...>>"
        )
    ) AS row_expectations
FROM sdp_bronze.event_log
WHERE event_type = 'flow_progress';

SELECT
    row_expectations.dataset,
    row_expectations.name,
    SUM(row_expectations.passed_records),
    SUM(row_expectations.failed_records)
FROM dq_source_vw
GROUP BY 1, 2;
```

## 3.13 Change Data Capture

**Change data capture** applies inserts, updates, and deletes from a source table to a target table. The operation type is usually an individual column.

### 3.13.1 SCD Type 1

**SCD type 1** overwrites with the latest value. It is ideal when only the most current data matters.

- On update, overwrite values of the same key.
- On delete, remove the record by key.
- On insert, insert the record.

### 3.13.2 SCD Type 2

**SCD type 2** provides historical tracking and versioning.

- Old records are preserved on update, with additional columns stating their validity period.
- On delete, the row is kept and marked inactive.

### 3.13.3 SDP Auto CDC

SDP has `AUTO CDC INTO` (previously `APPLY CHANGES INTO`). SCD can be defined by `STORED AS SCD TYPE 1`.

This replaces complex `MERGE INTO` batch logic, instead using syntax such as `APPLY AS DELETE WHEN`, `SEQUENCE BY`, and `KEYS`.

```sql
CREATE FLOW scd_type_1_flow AS
AUTO CDC INTO sdp_silver.scd_type_1_customers_silver
FROM STREAM sdp_bronze.customers_bronze
KEYS (customer_id)
APPLY AS DELETE WHEN operation = "DELETE" -- Optional; by default, deletes are not processed
SEQUENCE BY timestamp_datetime -- Order of operations
COLUMNS * EXCEPT (timestamp, _rescued_data, operation) -- Exclude columns
STORED AS SCD TYPE 1;
```
