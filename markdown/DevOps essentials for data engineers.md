# Chapter 4: DevOps Essentials for Data Engineers

**Table of Contents**

- [4.1 Pipeline Best Practices](#41-pipeline-best-practices)
- [4.2 Databricks Tools for Software Engineering Practices](#42-databricks-tools-for-software-engineering-practices)
- [4.3 PySpark Modularization](#43-pyspark-modularization)
- [4.4 DevOps in Databricks Pipelines](#44-devops-in-databricks-pipelines)
- [4.5 DevOps Lifecycle](#45-devops-lifecycle)
- [4.6 Databricks Lakeflow DevOps](#46-databricks-lakeflow-devops)
- [4.7 DataOps](#47-dataops)
- [4.8 MLOps](#48-mlops)
- [4.9 CI/CD](#49-cicd)
  - [4.9.1 Continuous Integration](#491-continuous-integration)
  - [4.9.2 Test Levels](#492-test-levels)
  - [4.9.3 Continuous Delivery and Deployment](#493-continuous-delivery-and-deployment)
- [4.10 Example Project Planning](#410-example-project-planning)
  - [4.10.1 Deliverable](#4101-deliverable)
  - [4.10.2 Tasks](#4102-tasks)
  - [4.10.3 Databricks Assets](#4103-databricks-assets)
- [4.11 Environment Isolation](#411-environment-isolation)
- [4.12 PySpark Unit Tests](#412-pyspark-unit-tests)
- [4.13 PySpark Integration Tests](#413-pyspark-integration-tests)
  - [4.13.1 Spark Declarative Pipeline Expectations](#4131-spark-declarative-pipeline-expectations)
  - [4.13.2 Lakeflow Job Integration Tests](#4132-lakeflow-job-integration-tests)
- [4.14 Git Version Control](#414-git-version-control)
- [4.15 Deploying Databricks Assets](#415-deploying-databricks-assets)
- [4.16 Declarative Automation Bundles](#416-declarative-automation-bundles)
  - [4.16.1 Example Pipeline Settings YAML](#4161-example-pipeline-settings-yaml)
- [4.17 Databricks Asset Bundles Best Practices](#417-databricks-asset-bundles-best-practices)

## 4.1 Pipeline Best Practices

Pipeline best practices can be borrowed from software engineering best practices:

1. **Coding:** Write readable code that is easy to navigate, understand, and maintain. Use consistent and descriptive naming conventions, and use modular design to break work into smaller reusable components.
2. **Documenting:** Enhance collaboration and knowledge transfer.
3. **Automated testing:** Use isolated unit tests and integration tests.
4. **Version control and code review:** Use Git for history tracking and code review to catch bugs early and ensure adherence to standards.
5. **CI/CD:** Developers collaborate by committing, building, and testing a repository, and automate the release of code to production after testing.
6. **Isolated environments:** Use one workspace and catalog per environment.

## 4.2 Databricks Tools for Software Engineering Practices

Databricks tools for software engineering practices include:

- **Workspaces:** Develop code and unit tests in a workspace.
- **Git folders:** Provide version control.
- **Unity Catalog:** Can isolate environments and data access.
- **Deployment tools:** Databricks CI/CD tools.

## 4.3 PySpark Modularization

Modularize code for easier modification and testing of specific parts, for example, loading data or adding columns. Examples include using functions for reused logic.

The following implementation is not modularized:

```python
df = spark.read.csv("health.csv", header=True, inferSchema=True)
```

The following implementation is easier to change without affecting the whole script, reusable, and individually testable:

```python
def load_data(file_path):
    return spark.read.csv(
        file_path,
        header=True,
        inferSchema=True,
    )
```

## 4.4 DevOps in Databricks Pipelines

**DevOps** fosters collaboration between development and operations teams to automate Lakeflow, streamline processes, and ensure continuous delivery. It enables:

- Faster deployment cycles.
- Improved collaboration.
- Enhanced system reliability.
- Better scalability.

## 4.5 DevOps Lifecycle

The DevOps lifecycle consists of:

1. **Plan:** Define goals, requirements, and team alignment.
2. **Code:** Write the application.
3. **Build:** Compile code into executables and align dependencies.
4. **Test:** Automate testing for the code and catch bugs.
5. **Release:** Package the application as a production-ready rollout.
6. **Deploy:** Push the application to production and users.
7. **Operate:** Monitor performance and manage resources.
8. **Monitor:** Track feedback and continuously improve.

## 4.6 Databricks Lakeflow DevOps

**Databricks Lakeflow DevOps** automates:

- CI/CD.
- Version control.
- Production-grade jobs.
- Orchestration and automation.
- System performance monitoring.

## 4.7 DataOps

**DataOps** applies DevOps principles to automate pipeline management and ensure smooth end-to-end data processing. It also applies to centralizing data discovery and governance and establishing lineage.

## 4.8 MLOps

**MLOps** streamlines machine learning model deployment by treating model code as software and the model as data.

## 4.9 CI/CD

**CI/CD** is a subset of DevOps:

- **Continuous Integration (CI)** emphasizes planning, development, environment management, and testing.
- **Continuous Delivery/Deployment (CD)** emphasizes automating release processes, deployment, operation, and monitoring.

CI precedes CD.

```text
[CI] Develop -> Build -> Test -> Version control -> [CD] Deploy to stage -> Deploy to prod
```

### 4.9.1 Continuous Integration

CI involves regularly merging code from multiple contributors and running automated tests to ensure code quality.

Branching and testing strategies are important decisions for an organization.

Benefits include:

- Early issue detection.
- Faster development cycles.
- Improved collaboration and code quality through regular integration, which leads to more modular code.
- Automated testing and validation that ensures stability with existing features.

### 4.9.2 Test Levels

| Test level | Scope |
|---|---|
| **Unit tests** | Lowest level; tests individual functions and methods in isolation, for example custom PySpark functions. |
| **Integration tests** | Tests interaction between components or systems, for example job interactions. |
| **System tests** | Tests the entire application, ensuring all parts work together in the real world, for example an end-to-end pipeline in a job. |

### 4.9.3 Continuous Delivery and Deployment

CD involves automatically pushing changes to staging with the ability to deploy to production at any time.

- **Continuous Delivery:** Automated process of pushing changes to staging or pre-production, but deployment to production remains manual.
- **Continuous Deployment:** Automated process where each change passing tests is immediately deployed to production.

## 4.10 Example Project Planning

### 4.10.1 Deliverable

Visualize health data.

### 4.10.2 Tasks

- Ingest daily incremental CSV data to the bronze layer.
- Create a clean silver table.
- Create gold tables to share with consumers.

### 4.10.3 Databricks Assets

- Workspace notebooks.
- Spark Declarative Pipelines.
- Lakeflow jobs.
- Compute.

## 4.11 Environment Isolation

Data has environments, each with its own workspace and catalogs, which automatically isolate storage:

| Environment | Characteristics |
|---|---|
| **Development** | Uses a small subset of production data, which can be synthetic or anonymized. |
| **Staging** | Volume and structure mirror production; sensitive information can be scrubbed. |
| **Production** | Uses live data, is fully operational, contains real user data, and requires high security and compliance standards. |

## 4.12 PySpark Unit Tests

Unit tests test one specific function with a small amount of data, catching bugs before deployment.

Subsequent refactoring is easier because changes will not break anything, simplifying debugging. Best practices include:

- Using `assert` statements.
- Allowing automatic discovery and running of all tests with simple configuration.
- Using plugins for extended coverage and parallel tests.

```python
from pyspark.testing.utils import assertDataFrameEqual, assertSchemaEqual
```

The helper functions are:

```python
assertDataFrameEqual(actual, expected[, ...])
assertSchemaEqual(actual, expected)
```

Example:

```python
from pyspark.sql.functions import col, when


def add_new_col(df, new, s_col):
    return df.withColumn(
        new,
        when(col(s_col) == 0, "Normal").otherwise("Unknown"),
    )


def test_add_new_col():
    data = [(0,), (1,), (-1,), (None,)]
    columns = ["value"]
    df = spark.createDataFrame(data, columns)

    actual_df = add_new_col(df, "new_value", "value")
    expected_data = [
        (0, "Normal"),
        (1, "Unknown"),
        (-1, "Unknown"),
        (None, "Unknown"),
    ]
    expected_df = spark.createDataFrame(
        expected_data,
        ["value", "new_value"],
    )

    assertDataFrameEqual(actual_df, expected_df)
```

The difference in the DataFrame will throw an error.

Pytest can also be executed in Databricks. When a file path is given, pytest runs scripts with filenames matching `test_*.py`.

The relative path can be configured in the `pytest.ini` file. GitHub Actions can be used together for pushing code.

## 4.13 PySpark Integration Tests

There are two ways to execute integration tests.

### 4.13.1 Spark Declarative Pipeline Expectations

The same Spark Declarative Pipeline code defining transformation logic is executed regardless of environment: development, staging, or production datasets.

Use Spark Declarative Pipeline expectations on materialized views to validate the pipeline, comparing the output of the tested pipeline against known facts, such as:

- Row count.
- Distinct values.

### 4.13.2 Lakeflow Job Integration Tests

Create a Lakeflow Job with each task running a notebook that specifies the test:

1. Put a unit test task in front of the pipeline. The pipeline does not need expectations.
2. If the unit test fails, the subsequent job pipeline will fail.
3. After the pipeline, add an integration test, for example, to validate row count, table creation, and value range checks.
4. If the integration tests pass, the job can complete end-to-end.

## 4.14 Git Version Control

Git version control helps avoid:

- Development silos that isolate development and team operations.
- Independent development that leads to duplicated code and inconsistent standards.

It also enables:

- Tracking and reverting changes.
- Scaling branching, merging, and CI/CD.

Lakeflow jobs allow third-party Git tools, such as:

- Azure DevOps.
- GitHub.
- GitLab.
- Bitbucket.

These tools can be integrated to provide a visual Git client and API. Personal access tokens are used to connect to Databricks.

Databricks Git folders exist in workspaces and are linked to remote Git repositories, enabling common operations such as:

- Clone.
- Commit.
- Push.
- Pull updates.
- Branch.

Automations can be set up to create Databricks repositories for all Git repositories.

## 4.15 Deploying Databricks Assets

1. **REST API:** Flexible but more complex; good for custom integrations.
2. **Databricks CLI:** Limited flexibility; easier to use.
3. **SDK:** Available for Python, Go, Java, and R; easiest to use; good for embedding Databricks functionality in applications.

## 4.16 Declarative Automation Bundles

**Declarative Automation Bundles** streamline deployment by providing an exact definition of the Databricks resources used within a project with validation support.

YAML files are used to specify resources, such as:

- Notebooks.
- Jobs.
- Machine learning models.

They also specify project configuration in a resource-as-code manner. This reduces manual errors and ensures consistency.

### 4.16.1 Example Pipeline Settings YAML

```yaml
resources:
  pipelines:
    pipeline_sdk_health_etl_dev:
      name: pipeline_sdk_health_etl_dev
      configuration:
        target: development
        raw_data_path: /Volumes/pipeline_sdk_health_etl_dev/default/health
      libraries:
        - notebook:
            path: /Workspace/Users/user@example.com
      catalog: dev
      serverless: true
```

## 4.17 Databricks Asset Bundles Best Practices

Databricks Asset Bundles are the recommended practice for creating, deploying, developing, and testing jobs. They feature software engineering practices in the following ways:

1. **Version control:** Databricks Asset Bundles integrate with Git-based Lakeflow jobs.
2. **Code review:** Enable code review through pull requests in Git Lakeflow jobs.
3. **Testing:** The Databricks CLI can be used with Databricks Asset Bundles to run tests on bundles in isolated environments.
4. **Continuous integration:** Databricks Asset Bundles integrate with GitHub Actions to automate validation, deployment, and execution of Lakeflow jobs.

With Databricks Asset Bundles, team members can:

1. Build the project bundle locally.
2. Perform version control with the project repository by merging pull requests and pulling changes.
3. Manually deploy the project repository to test changes in a development workspace.
4. When changes are committed, trigger a notification to implement the CI/CD pipeline to staging and production.
