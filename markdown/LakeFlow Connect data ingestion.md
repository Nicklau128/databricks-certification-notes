# Chapter 1: LakeFlow Connect Data Ingestion

**Table of Contents**

- [1.1 Lakeflow Connect](#11-lakeflow-connect)
  - [1.1.1 Connector Types](#111-connector-types)
  - [1.1.2 Ingestion Methods](#112-ingestion-methods)
- [1.2 Delta Lake](#12-delta-lake)
- [1.3 Storage Hierarchy](#13-storage-hierarchy)
- [1.4 Volumes](#14-volumes)
- [1.5 Object Storage Ingestion with Standard Connectors](#15-object-storage-ingestion-with-standard-connectors)
  - [1.5.1 CTAS: Create Table As](#151-ctas-create-table-as)
  - [1.5.2 COPY INTO](#152-copy-into)
  - [1.5.3 Auto Loader](#153-auto-loader)
- [1.6 Ingesting File Metadata](#16-ingesting-file-metadata)
- [1.7 Rescued Data](#17-rescued-data)
- [1.8 JSON Data Structure](#18-json-data-structure)
- [1.9 Parsing and Flattening JSON](#19-parsing-and-flattening-json)
  - [1.9.1 Store as Plain STRING](#191-store-as-plain-string)
  - [1.9.2 Convert to STRUCT](#192-convert-to-struct)
  - [1.9.3 Use VARIANT](#193-use-variant)
- [1.10 Basic Type Conversion: Base64](#110-basic-type-conversion-base64)
- [1.11 MERGE Statement](#111-merge-statement)
- [1.12 Managed Connectors](#112-managed-connectors)
  - [1.12.1 SaaS Ingestion](#1121-saas-ingestion)
  - [1.12.2 Database Ingestion](#1122-database-ingestion)
  - [1.12.3 Partner Connect](#1123-partner-connect)
- [1.13 Databricks UI Data Ingestion Options](#113-databricks-ui-data-ingestion-options)
- [1.14 Beyond Connectors](#114-beyond-connectors)
  - [1.14.1 Lakehouse Federation](#1141-lakehouse-federation)
  - [1.14.2 Zerobus](#1142-zerobus)
  - [1.14.3 Delta Sharing](#1143-delta-sharing)
- [1.15 Databricks Marketplace](#115-databricks-marketplace)

## 1.1 Lakeflow Connect

**Lakeflow Connect** is a unified platform managed by Databricks for data ingestion.

### 1.1.1 Connector Types

1. **File upload:** Upload a file to a volume and create a table from the file.
2. **Standard connector:** Connect to object storage or Kafka.
3. **Managed connector:** Connect to SaaS applications, on-premises databases, or cloud databases.

### 1.1.2 Ingestion Methods

1. **Batch:** Scheduled batches that traditionally process all records.
2. **Incremental batch:** Process only new data, for example with `COPY INTO` or `CREATE OR REFRESH STREAMING TABLE`.
3. **Streaming:** Process data in near real time or in micro-batches.

## 1.2 Delta Lake

**Delta Lake** is a storage format with:

- Full ACID properties.
- Time travel to revert to or query previous versions.
- Schema enforcement to preserve data integrity while allowing schema evolution.

Data is stored as:

- Parquet files.
- JSON Delta transaction logs.
- Metadata.

External data sources are ingested as Unity Catalog tables in Databricks, which are different from conventional Delta Lake.

## 1.3 Storage Hierarchy

The storage hierarchy is:

```text
<catalog>.<schema>.<object>
```

Objects include:

- Tables.
- Views.
- Volumes.
- Models.
- Functions.

The compute cluster name on the notebook should match the schema when that schema is actively used, for example the name of the database.

```sql
DESCRIBE SCHEMA;
DESCRIBE TABLE EXTENDED;
```

## 1.4 Volumes

**Volumes** are Unity Catalog objects that enable governance of non-tabular datasets stored in cloud object storage, including access, storage, and organization.

Volumes can be:

- Managed.
- External.

The hierarchy is:

```text
Catalog > schema > volume (for example, delta or raw)
```

```sql
LIST '/Volumes/catalog/schema/volume/folder'; -- List all file metadata
```

## 1.5 Object Storage Ingestion with Standard Connectors

### 1.5.1 CTAS: Create Table As

**CTAS** creates a table from query output:

```sql
CREATE TABLE new_table AS
SELECT *
FROM read_files(
    </path>,
    format => 'file_type',
    sep => 'delimiter',
    header => true,
    schema => 'order_id BIGINT, email STRING',
    rescuedDataColumn => '_rescued_data'
); -- CSV, JSON, Parquet, Avro, text
```

The schema is inferred during reading or manually defined.

Characteristics:

- High latency.
- Not idempotent.
- Good for ad hoc ingestion.
- Can be scheduled.

### 1.5.2 COPY INTO

```sql
CREATE TABLE new_table;

COPY INTO new_table
FROM '</path>'
FILEFORMAT = <file_type>
FORMAT_OPTIONS();
```

`COPY INTO`:

- Skips files that have already been copied.
- Processes only new files.
- Is therefore idempotent.
- Can force or merge the schema.
- Is good for scheduled incremental batch ingestion with moderate latency when thousands of files are continuously added to object storage, which Databricks can automatically detect.

When schema mismatches occur, allow schema merging by adding `COPY_OPTIONS('mergeSchema' = 'true')`:

```sql
COPY INTO new_table
FROM '</path>'
FILEFORMAT = <file_type>
FORMAT_OPTIONS()
COPY_OPTIONS('mergeSchema' = 'true');
```

Alternatively, create an empty schema table and then copy into it.

### 1.5.3 Auto Loader

```sql
CREATE OR REFRESH STREAMING TABLE catalog.schema.table
SCHEDULE EVERY 1 HOUR AS
SELECT *
FROM STREAM read_files(
    '</path>',
    format => '<file_type>'
);
```

**Auto Loader**:

- Is built on Spark Structured Streaming.
- Supports both Python and serverless Declarative Pipelines in SQL.
- Is good for incremental batch or streaming ingestion for one million or more files per hour.
- Is fully idempotent.
- Automatically detects schema changes and handles new columns.

A **streaming table** is a specific table type in Databricks SQL suited for incremental streaming and also accepts Kafka.

Python example:

```python
(
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "<checkpoint_path>")
    .load("/Volumes/catalog/schema/files")
    .writeStream.option("checkpointLocation", "<checkpoint_path>")
    .trigger(processingTime="5 seconds")
    .toTable("catalog.database.table")
)
```

## 1.6 Ingesting File Metadata

File metadata can be appended as columns to the Delta table it creates, which is useful for auditing and lineage.

Examples include:

- Last modification time of the file.
- Name of the file.

`_metadata.file_modification_time` and `_metadata.file_name` then appear as `file_modification_time` and `file_name` columns in the resulting Delta table.

## 1.7 Rescued Data

Data that does not match the fields or is unparseable during ingestion can be retained as **rescued data** instead of being dropped.

Rescued data is stored as JSON-formatted strings in the `_rescued_data` column:

- If a row has no schema mismatch, `_rescued_data` is null.
- If a mismatch occurs, the affected column is null and `_rescued_data` contains the original value.

For example, if column `cost` is type `BIGINT` but a string `'$100'` is parsed:

- The `cost` column for that row is null.
- `_rescued_data` contains:

```json
{
  "cost": "$100",
  "_file_path": "<file_path>"
}
```

## 1.8 JSON Data Structure

JSON data consists of:

- **Objects:** Anything in `{}`, including nested objects within values.
- **Keys:** Always strings in `"`, with one value.
- **Values:** Strings, numeric values, Boolean values, arrays in `[]`, or nested objects.

## 1.9 Parsing and Flattening JSON

It is common for columns in files to contain JSON objects formatted as strings, such as `'{"key": value}'`. Parsing and flattening are needed to ingest them.

### 1.9.1 Store as Plain STRING

Storing JSON as plain `STRING` can hold any JSON because there is no constraint, but it is less performant.

```sql
SELECT json_column:name;
SELECT json_column:address:city; -- Access nested objects, for example '{"address": {"city": "NYC"}}'
```

### 1.9.2 Convert to STRUCT

Convert JSON to a `STRUCT` with a defined schema to enforce the schema and maintain integrity. This is more efficient than `STRING`.

The trade-off is that issues can arise when the JSON structure changes.

In Databricks SQL:

- Object: `STRUCT<>`
- Array: `ARRAY<>`

Example:

```sql
STRUCT<
    name: STRING,
    address: STRUCT<
        city: STRING,
        state: STRING
    >,
    age: INT
>
```

The struct schema of a JSON string can be derived with `schema_of_json`:

```sql
SELECT schema_of_json('sample JSON string');
```

This returns the structure.

A column with that schema can be created with `from_json`:

```sql
SELECT
    from_json(json_col, 'struct schema') AS struct_column
FROM table;
```

This returns a struct column.

Copy the result of `schema_of_json` and paste it into `CREATE TABLE`:

```sql
CREATE TABLE table_struct AS
SELECT *
EXCEPT (decoded_value),
    from_json(decoded_value, 'result') AS value
FROM kafka_bronze_decoded;
```

The `value` column has type `STRUCT`.

To access a nested field:

```sql
SELECT value.geo.city
FROM table;
```

Arrays can be exploded from one array into multiple rows, returning rows composed of elements of the array:

```sql
SELECT explode(value.items) AS item_in_array
FROM table;
```

If the array is null, use `explode_outer()`:

```sql
SELECT explode_outer(value.items) AS item_in_array
FROM table;
```

### 1.9.3 Use VARIANT

Use `VARIANT` for any type of data without a schema.

Objects, arrays, and scalars can be stored with binary encoding and are supported across Delta Lake, Iceberg, and Parquet.

The `parse_json()` function returns a column of type `VARIANT`:

```sql
CREATE TABLE AS
SELECT
    decoded_key,
    parse_json(decoded_value) AS json_variant_value
FROM bronze_table;
```

```sql
SELECT json_variant_value:device
FROM table; -- Returns the device column as type VARIANT
```

```sql
SELECT json_variant_value:device :: STRING
FROM table; -- Casts as STRING
```

## 1.10 Basic Type Conversion: Base64

JSON strings can be encoded in Base64 format. Decode them to human-readable strings with the `unbase64` function:

```sql
SELECT
    value AS encoded_value,
    CAST(unbase64(value) AS STRING) AS decoded_value
FROM kafka_events_bronze_raw;
```

JSON string columns can be flattened by extracting columns into new columns.

> **Note:** The lack of a defined schema for JSON strings can lead to integrity issues, and additional code will be needed to parse and retrieve data.

## 1.11 MERGE Statement

The `MERGE` statement can handle inserts, updates, and deletes on Delta tables for SCD, CDC, and data synchronization:

```sql
MERGE INTO target
USING source
ON target.id = source.id
WHEN MATCHED AND source.status = 'update'
    THEN UPDATE SET
        target.email = source.email,
        target.status = source.status
WHEN MATCHED AND source.status = 'delete'
    THEN DELETE
WHEN NOT MATCHED
    THEN INSERT (id, email, status);
```

Schema evolution is natively supported with `MERGE WITH SCHEMA EVOLUTION`:

```sql
MERGE WITH SCHEMA EVOLUTION INTO target
USING source
ON target.id = source.id
WHEN MATCHED AND source.status = 'update'
    THEN UPDATE SET *
WHEN MATCHED AND source.status = 'delete'
    THEN DELETE
WHEN NOT MATCHED
    THEN INSERT *;
```

## 1.12 Managed Connectors

**Managed connectors** simplify data ingestion from enterprise applications and databases through a UI.

### 1.12.1 SaaS Ingestion

Lakeflow Serverless Declarative Pipelines:

1. Collect credentials from Unity Catalog.
2. Reach out to the data source API with those credentials.
3. Store data in streaming Delta tables.

### 1.12.2 Database Ingestion

Database ingestion includes on-premises databases and private clouds behind firewalls.

**Ingestion Gateway**:

- Handles credentials.
- Can be deployed within the private network if Private Link is not available.
- Improves load balancing.
- Allows one gateway to speak to the database and fan out to several downstream pipelines, controlling the number of direct connections to the database.
- Can extract snapshots, CDC logs, metadata, and staging data in the Unity Catalog volume.

The Unity Catalog volume is a staging area that also stores state management. Access is limited to the user of the pipeline.

### 1.12.3 Partner Connect

**Partner Connect** allows the creation of trial accounts with selected Databricks partners for testing and potentially adopting their solutions.

Examples include:

- Fivetran.
- Alteryx.
- Qlik.

## 1.13 Databricks UI Data Ingestion Options

The Databricks UI Data Ingestion UI has these categorical options:

1. **File upload to Unity Catalog volume.**
2. **Databricks connectors:** Amazon S3, GA4, Google Drive, Redshift, BigQuery, Snowflake, Postgres, ServiceNow, Zendesk, and Kafka.
3. **Custom connectors:** Mixpanel, Zoho, and Microsoft Teams.
4. **Partner connectors:** Fivetran, Snowplow, and Matillion.

## 1.14 Beyond Connectors

### 1.14.1 Lakehouse Federation

**Lakehouse Federation** directly queries external databases and warehouses.

It is useful for:

- Ad hoc reporting.
- Exploring ETL pipelines.
- Supporting workloads during incremental migration.

### 1.14.2 Zerobus

**Zerobus** is a Lakeflow Connect API that allows event data to be written directly to Unity Catalog at high throughput and near real time.

It is useful for:

- IoT.
- Clickstreams.

### 1.14.3 Delta Sharing

**Delta Sharing** securely shares data with platforms outside of Databricks.

## 1.15 Databricks Marketplace

The **Databricks Marketplace** is an open exchange for:

- Datasets.
- Notebooks.
- Dashboards.
- Machine learning models.

It is powered by the Delta Sharing standard, which supports live, up-to-date data.
