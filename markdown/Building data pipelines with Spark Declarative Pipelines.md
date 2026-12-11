# Building Data Pipelines with Spark Declarative Pipelines

## Lakeflow and Spark Declarative Pipelines

Alongside Lakeflow Connect and Jobs, **Spark Declarative Pipelines** is a key component of Lakeflow. It is a framework for building batch and streaming pipelines with SQL or Python.

## Reliable Pipeline Challenges

Reliable pipelines face challenges such as:

- Labor intensity: locate the data and handle requests from different stakeholders.
- Operational complexity: manual backfills, dependencies, checkpoints, retries, version control, and infrastructure.
- Siloed batch and streaming workloads.

**Spark Declarative Pipelines** shifts focus entirely to transformation logic.

## SDP Benefits

1. **Simple pipeline authoring:** Define ingestion in SQL or Python. Lakeflow manages orchestration logic, built-in error handling, and dependency management.
2. **Intelligent transformation:** Automatic scaling and automatic recovery from failures.
3. **Unified batch and streaming:** One platform handles both, adapts and optimizes performance and cost, and uses the same code for both modes.
4. **Automated operations:** Out-of-the-box best-practice pipelines automate dependency management and data quality rules.

## Incremental Processing

In incremental processing, **Auto Loader** uses checkpoints to track what data has already been ingested, so only new data is processed.

**Materialized views** can be incremental or full refresh, for example in the gold layer.

## Creating and Managing Pipelines

### Pipeline Creation

SDPs can be created from the Workspace menu by selecting **Create ETL pipeline**, or from **Create ETL pipeline** in the Jobs & Pipelines menu. Scripts live under transformation folders.

### Pipeline Configuration

From the UI, a schedule can be specified, team members can be added, and compute mode can be selected.

Performance and pipeline graphs are visible from the UI **result terminal**.

## Datasets Supported by SDP

The syntax difference from Delta Live Tables is dropping the `LIVE` keyword in DDLs.

### Streaming Tables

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

### Materialized Views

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

### Views

**Views** are virtual tables with no physical data.

- **Temporary views** exist only during the runtime of the pipeline and are not registered in Unity Catalog.
- **Views** are stored in Unity Catalog.
- Views cannot have streaming queries.
- Views cannot be the source for a streaming pipeline.

```sql
CREATE VIEW orders_active_view AS
SELECT * FROM orders_silver;
```

## Dependency Resolution

The powerful feature of SDP is that it resolves dependencies automatically, managing the execution order of tables and views referenced across DDLs.

## SDP UI

The SDP UI has a **Multi-File editor** to view pipeline assets, SQL and Python scripts, DAG graphs, run results, and execution insights.

Pipeline settings can be directly edited in one place, configuring compute, code assets, and parameters.

### Compute Settings

| Compute option | Characteristics |
|---|---|
| **Serverless** | Recommended; supports incremental materialized view refresh and a cost-based optimizer. |
| **Classic fixed-size cluster** | Requires permission control; can still autoscale based on workload. |

### Code Assets

Code assets specify the locations of pipeline source code:

- **Pipeline Root Folder:** Set to include all files in that path.
- **Source Code:** Specify individual subfolders to include, such as SQL files, Python files, and notebooks.

### Configuration

Use key-value pairs to parameterize code, enabling common parameters across files for easy updating. Reference configuration values with `"${PARAM}"`.

### Budget

Use cost limits and controls.

## Data Quality

### Expectations

**Expectations** are data quality rules in SDP:

```sql
CONSTRAINT constraint_name EXPECT (column_condition) ON VIOLATION action;
```

### Violation Actions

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

## Streaming Joins

### Stream-Snapshot Join

A **stream-snapshot join** incrementally joins a streaming table to a static table, creating a streaming table.

Every new record in the streaming table is matched against the whole static table, while old records are not reprocessed. This is useful for enriching fact stream tables with information from static dimension tables.

### Joining Stream Tables with a Materialized View

Join two streaming tables every time the pipeline is run, producing a materialized view to efficiently handle both streams and keep results current.

By default, the materialized view processes all historical and new rows. Depending on configuration, the materialized view can incrementally refresh as new data arrives. This is useful when both tables update dynamically.

### Stream-Stream Join

A **stream-stream join** incrementally joins two streaming tables without processing past data, making use of watermarking and windowing logic.

This is useful for detecting the latest relationships between events happening close together in time, for example, clickstream data and real-time ad impressions. The output is also a streaming table.

## Pipeline Scheduling and Monitoring

### Scheduling

Scheduling can be recurring from minutes to continuous. The pipeline refreshes the tables using data available at the start of execution, stopping once updates are done.

For streaming workloads, continuous mode is available. The system monitors dependencies and only updates when source data changes, which is best for freshness and responsiveness.

### Notifications

Notifications can be configured to fire on **Start**, **Success**, and **Failure**. Any combination of the three can be chosen.

### Event Log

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

## Deploying Pipelines to Production

### Example: Joining Bronze Orders with Bronze Status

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

### Running a Pipeline

To run a pipeline, navigate to the button on the UI, which has these options:

- **Run with full table refresh**
- **Dry run**
- **Run now with different settings**: compute, environment, configuration, and notifications

### Event Log Querying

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

## Change Data Capture

**Change data capture** applies inserts, updates, and deletes from a source table to a target table. The operation type is usually an individual column.

### SCD Type 1

**SCD type 1** overwrites with the latest value. It is ideal when only the most current data matters.

- On update, overwrite values of the same key.
- On delete, remove the record by key.
- On insert, insert the record.

### SCD Type 2

**SCD type 2** provides historical tracking and versioning.

- Old records are preserved on update, with additional columns stating their validity period.
- On delete, the row is kept and marked inactive.

### SDP Auto CDC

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
