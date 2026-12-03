# InsureSight Airflow Orchestration

## Purpose

Airflow coordinates the end-to-end InsureSight data engineering workflow.

## Pipeline Flow

1. Trigger Azure Data Factory ingestion.
2. Execute Databricks batch transformations.
3. Execute Databricks streaming processing.
4. Monitor task dependencies, retries and execution status.

## DAG

insuresight_end_to_end_pipeline

## Responsibilities

- Cross-platform orchestration
- Dependency management
- Retry handling
- Execution monitoring
- Pipeline scheduling

ADF handles Azure batch ingestion.
Airflow coordinates the broader workflow.

Credentials and connection configurations must remain outside source control.
