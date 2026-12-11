# Deploy Workflows with LakeFlow Jobs

## Unity Catalog

**Unity Catalog** is a centralized data catalog providing access control, auditing, lineage, quality monitoring, and data discovery across workspaces.

Optimized storage formats are Delta Lake, Parquet, and Iceberg.

## Lakeflow

**Lakeflow** is an end-to-end platform for ingestion, transformation, and orchestration.

1. **Lakeflow Connect:** Ingestion connectors for apps, databases, message buses, and cloud storage.
2. **Spark Declarative Pipelines:** Framework for building batch and streaming pipelines with SQL and Python.
3. **Lakeflow Jobs:** Workflow automation orchestrator to schedule, optimize, and manage repeatable processes.

## External Orchestrators

External orchestrators exist across platforms, including Airflow, Amazon Managed Airflow, Azure, and GCP, which also have in-house orchestrators. They are not unified.

Such tools introduce:

- Higher costs of ownership.
- Lower reliability.
- Difficulty with root-cause analysis.

## Lakeflow Jobs Architecture

Lakeflow Jobs unifies orchestration, integrating with:

- Ingestion.
- Processing with Photon.
- Governance with Unity Catalog.
- Storage.
- Machine learning.

**Control Flow** is a task dependency manager.

**Observability** is for monitoring and troubleshooting.

## Jobs and Tasks

### Jobs

A **job** is a resource for scheduling and coordinating work.

### Tasks

A **task** is a single unit of work within a job that executes a workload, such as:

- Notebooks.
- Spark Declarative Pipelines.
- SQL files.
- Python scripts.
- dbt.
- Power BI.

### Task Dependency Modes

- Sequential.
- Parallel.
- Conditional.
- Modular jobs.

### Job Triggers

- Scheduled CRON.
- File arrival.
- Table updates.
- API.
- Continuous.
- Manual.

## Task Definition

Task definition is done through the Lakeflow Jobs UI. A task definition includes:

- Task name.
- Type, such as Notebook.
- Source, such as workspace.
- Path.
- Compute.
- Dependencies.
- Parameters.
- Notification enabling.

Job scripts can use Python, Scala, Java, R, or SQL.

Each task has its own compute configuration. Tasks in one job can share or use different compute.

## Compute Options

| Compute option | Characteristics |
|---|---|
| **Interactive clusters** | All-purpose shared clusters for ad hoc exploration. |
| **Job clusters** | Production grade; turns off when the job ends; can be used across jobs; 50% cheaper but has startup times of 4-6 minutes due to cloud-provider latency; good for flexibly timed workloads. |
| **Serverless** | Fully Databricks-managed with auto-scaling and performance optimization; low cost of ownership. |
| **SQL Warehouse** | Built for SQL queries, dashboards, and BI; has high concurrency and auto-scaling with fixed sizes such as XS and S through Intelligent Workload Management; automatically starts and stops. |

## Common DAG Workload Patterns

1. **Sequence:** Medallion layers, cleaning, and processing.
2. **Funnel:** Combine sources for consolidation, join tables, and create dashboards.
3. **Fan-out:** Ingest one source and distribute it downstream, including conditional fans.
4. **Looping:** State-wise iterations, for example in continuous tasks.

## Task Configuration Options

### Parameters

#### Task-Level Parameters

**Task-level parameters** are key-value pairs or JSON for one task and always override job parameters when specified.

#### Job-Level Parameters

**Job-level parameters** propagate to all tasks in the job, for example, setting a common default value for all tasks when both the task and job have the same parameter key.

Orchestration patterns such as conditional logic, looping, and context passing can be configured through parameters:

- Conditional parameters can use data conditions, environment settings, and business rules.
- Downstream tasks can receive information from upstream tasks.
- Job parameters can be overridden when a job runs, so the job behaves differently depending on scenarios such as environment or date range.

Common parameter examples include:

- Catalog name.
- Schema name.
- Environment.
- Processing dates.

Parameters can be added and defined in the UI and accessed with `dbutils.widgets.get("PARAMETER_NAME")` in Python:

```python
dbutils.widgets.get("PARAMETER_NAME")
```

To access a parameter from another task, use:

```python
dbutils.jobs.taskValues.get(
    taskKey="TASK_NAME",
    key="PARAMETER_NAME",
)
```

To dynamically assign a value in code, use:

```python
dbutils.jobs.taskValues.set(
    key="PARAMETER_NAME",
    value=value,
)
```

Alternatively, **Dynamic Value Reference** allows parameter referencing across tasks in the UI with `{{ }}` notation:

```text
{{ job.start_time.day }}
{{ job.parameters.environment }}
{{ task.name }}
{{ task.retry_count }}
{{ tasks.TASK_NAME.values.PARAMETER_NAME }}
```

Use the final reference to access upstream task values.

### Notification Alerts

Notification alerts can be configured at both the task and job levels, for example:

- On completion.
- On failure.
- When a run lasts longer than expected.
- For streaming backlogs.

Consider who needs to know what, by when, and which actions they can take.

Destinations include:

- Email.
- Microsoft Teams.
- Slack.

### Retry Policy

A retry policy is also configured in the UI.

Consider downstream dependencies, such as failed tasks that impact other workflows and require them to be retried quickly, or business SLAs with strict timing that can limit the retry window.

## Job Schedules and Triggers

The trigger type is selected from the UI.

### Scheduled Triggers

Scheduled triggers use either CRON or simple hourly and daily options through the UI.

They are used in timely processing or streaming checkpoints for maintenance. Consider the time zone if the business spans regions.

### File Arrival or Other Event-Driven Triggers

Use file arrival or other event-driven triggers when processing data after partners upload it, for irregular IoT sensor data, or for other unpredictable logs.

Specify the file path. Consider processing only the relevant files and ignoring incomplete uploads.

### Continuous Triggers

Continuous triggers provide constant processing. Retry usually means restarting, but Databricks can ensure continuity through transient failures.

Examples include:

- Clickstream data for real-time dashboards.
- Always-on transaction streams for fraud detection.
- Change data capture.

### Table Update Triggers

Table update triggers improve freshness and can monitor inserts, updates, and deletes on multiple tables.

The latency can be configured to wait for more changes in a batch.

### Manual Triggers

Use manual triggers when a run should be started explicitly.

## Run-If Conditional Tasks

Execution depends on upstream task outcomes:

| Option | Behavior |
|---|---|
| **All succeeded** | Wait until all tasks have succeeded. |
| **At least 1 succeeded** | Usually used when there are redundant parallel paths. |
| **None failed** | Allows skipping upstream tasks as long as they did not explicitly fail. |
| **All done** | Runs after all upstream tasks are done. |
| **All failed** | Runs when all upstream tasks fail. |

Run-if conditional tasks provide cascade failure prevention.

## If-Else Tasks

**If-Else tasks** allow Boolean branching based on specific conditions, such as data quality, row counts, and operators `==`, `!=`, and inequalities.

Examples include:

- Using different processing tasks based on data volume.
- Running different tasks based on environment parameters.
- Branching based on data quality checks, such as null percentage.

From the UI, an If-Else task has a true and false path to link to dependent tasks.

## For-Each Tasks

A **For-Each task** iterates over an input array, such as `["A", "B", "C"]`, passing each element to the nested tasks.

The tasks generated by this can run in parallel depending on concurrency settings, providing better resource management. All tasks in this group belong to one larger **For-Each container** logical unit. If any downstream task depends on its success, all tasks within the container need to succeed.

Examples include:

- Processing data for each region in parallel.
- Handling different date ranges with the same logic.
- Applying the same analysis logic to different customer segments.

In the task definition, choose **For each** as the type and enter the array. Each task receives an array element as `{{ input }}`.

## Task Failure Handling

### Repair

**Repair** is a feature for rerunning and overriding task parameters.

When a task fails, the task and its parameters can be modified and run again through **Targeted Recovery**, which only reprocesses failed tasks. This improves resource utilization, speeds resolution, and reduces the risk of cascading failures.

Recovery scenarios include:

- **Configuration fix:** Correcting parameter values.
- **Resource adjustment:** Tuning compute or memory.
- **Code updates:** Updating task code.
- **Data quality issues:** Adjusting processing logic to handle data quality problems.

In the UI, click on a failed run and select **Repair run**, which opens a parameter input box. After each repair, the modifications are saved in history, with the number of attempts indicated.

## Job Performance Monitoring

### System Tables

**System tables** are built-in, read-only catalogs recording job activity across all workspaces in a region, enabling cost analysis, SLA compliance tracking, and resource optimization.

The `system.lakeflow` catalog includes:

- `jobs`: Basic metadata.
- `job_tasks`: Task metadata.
- `job_run_timeline`: Complete execution history of each job run.
- `job_task_run_timeline`: Task-level execution history.
- `pipelines`: Spark Declarative Pipelines.

### Spark UI

The **Spark UI** provides detailed insights for resource optimization. It includes:

- I/O bytes.
- Rows read and written.
- Time spent in pruning versus execution.
- Cluster configuration.
- Execution plans.
- File access patterns.
- Spills.

For example:

- High planning time means partition pruning needs improvement.
- High execution time means the join strategy or skews need optimization.

## Best Practices for Lakeflow Jobs

### Select the Right Compute Strategy

Select the right compute strategy for performance, operational, and cost considerations.

- **Serverless** is optimal because virtual machines start quickly and have high availability, and are shielded from cloud-provider disruptions. Photon Engine can be enabled to improve speed further.
- **Job clusters** are cheaper than interactive clusters, terminate when jobs finish, but are prone to cloud latency and require more configuration.
- **Interactive clusters** are costly for job runs with limited scalability because shared resources create performance unpredictability.

Classic compute costs include:

- Databricks Units.
- Infrastructure cost, such as virtual machines, network data transfer, and security.
- Operational cost, such as hours spent deploying, maintaining, automating, and managing costs.

The complexity of billing is hidden and requires cloud expertise.

Serverless costs include Databricks Units only because Databricks fully manages:

- Startup.
- Auto-scaling.
- Out-of-the-box performance optimization.

This provides an overall low total cost of ownership and reduces operational overhead and platform engineering efforts.

### Modular Design

Use a modular design to divide monolithic jobs into small, maintainable, reusable components orchestrated by the parent job.

- Break down jobs by business logic rather than technical structure.
- Allow independent testing to reduce deployment risk.
- Let different teams own different modules of the same workflow.

### Git Version Control

Use Git version control to:

- Prevent unintended changes.
- Maintain a single source of truth.
- Use CI/CD for testing before deployment.
- Allow multiple developers to collaborate using branches and pull requests.

During task creation, select **Git provider** as the source to link to a repository.

### Monitoring and Governance

Use service principals for job ownership, configure alerts for failures and delays, leverage **Repair & Run** to efficiently reprocess, and parameterize tasks for reusability.
