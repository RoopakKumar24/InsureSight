cd ~/insuresight

cat > docs/project_walkthrough.md <<'EOF'
# InsureSight — Project Walkthrough

## 1. Project Overview

InsureSight is an end-to-end insurance claims intelligence and leakage detection platform built around a Property and Casualty (P&C) insurance use case.

The platform combines batch data engineering and event-driven ingestion to consolidate claims, customer, policy, assessment, payment and claim-status information.

Its purpose is to identify potential claim leakage, payment discrepancies, duplicate transactions and settlement delays so that investigation teams can review them.

The platform highlights suspicious patterns for human investigation. It does not automatically determine fraud.

## 2. Business Problem

Insurance data is distributed across multiple operational entities. Without a consolidated data platform, it can be difficult to identify:

- Duplicate claims and duplicate payment references.
- Payments that exceed approved assessment amounts.
- Claims with missing assessments.
- Failed payments and payment discrepancies.
- Delayed claim settlements.
- Late-arriving claim-status updates.
- Inconsistent or incomplete claim information.

InsureSight brings these datasets together and creates analytical datasets for monitoring and investigation.

## 3. Technology Stack

| Component | Technology | Responsibility |
|---|---|---|
| Source database | MySQL | Stores operational insurance data |
| Data generation | Python | Creates synthetic insurance records |
| Batch ingestion | Azure Data Factory | Performs full and incremental ingestion |
| Data lake | Azure Data Lake Storage Gen2 | Stores ingested data |
| Data processing | Azure Databricks, PySpark, Spark SQL | Transforms and processes data |
| Storage format | Delta Lake | Provides reliable analytical storage |
| Streaming platform | Apache Kafka | Transports claim-status events |
| Streaming integration | Python producer and consumer | Publishes and consumes Kafka events |
| Orchestration | Apache Airflow | Coordinates pipeline execution |
| Version control | Git and GitHub | Stores project source code and documentation |

## 4. High-Level Architecture

### Batch pipeline

MySQL → Azure Data Factory → ADLS Gen2 → Databricks → Delta Lake Bronze → Silver → Gold

### Streaming pipeline

MySQL claim-status history → Python Kafka producer → Apache Kafka → Python consumer → ADLS Gen2 → Databricks streaming processing

### Orchestration

Apache Airflow coordinates the batch and Databricks processing workflows.

The streaming integration uses an ADLS bridge because the local Kafka broker running in Ubuntu WSL is not directly accessible from the cloud-hosted Databricks Free Edition environment.

Databricks processes the files arriving in ADLS using available-now micro-batches.

## 5. Source Data Model

The MySQL database contains eight tables.

| Table | Purpose |
|---|---|
| customers | Customer details |
| policies | Insurance policy information |
| claims | Claim records and claim attributes |
| claim_assessments | Assessment and approved claim amounts |
| claim_payments | Payment transactions and statuses |
| claim_status_history | Historical claim-status events |
| anomaly_injection_log | Catalogue of intentionally injected anomalies |
| etl_watermarks | Watermark and ingestion-run tracking |

Synthetic records are generated using Python to simulate operational insurance data, including selected data-quality and business anomalies.

## 6. Batch Ingestion with Azure Data Factory

Azure Data Factory is responsible for extracting data from MySQL and loading it into ADLS Gen2.

The ingestion design supports:

### Full load

- Reads the source tables.
- Copies the extracted records into the data lake.
- Establishes the initial data foundation for downstream processing.

### Incremental load

- Uses source change timestamps and watermark tracking.
- Identifies records that have changed since the previous successful ingestion.
- Loads new or updated records rather than repeatedly processing the entire dataset.
- Supports recurring ingestion.

ADF pipelines are organized so that individual source tables can be ingested through reusable child pipelines.

## 7. Databricks Medallion Architecture

Databricks performs the transformation and analytical processing.

### Bronze layer

The Bronze layer stores source data in Delta format.

Responsibilities:
- Preserve ingested source records.
- Maintain a structured representation of incoming data.
- Provide a foundation for downstream transformations.

### Silver layer

The Silver layer contains cleaned and standardized data.

Responsibilities:
- Apply data-quality rules.
- Handle duplicate records.
- Standardize data types and values.
- Apply business transformations.
- Prepare reliable datasets for analytics.

### Gold layer

The Gold layer contains business-oriented analytical datasets.

The project includes:

| Dataset | Purpose |
|---|---|
| claims_360 | Consolidated claim-level information |
| payment_reconciliation | Compares payment information with assessment information |
| claim_leakage | Highlights potential claim leakage patterns |
| settlement_analytics | Supports settlement analysis |
| claim_status_metrics | Provides claim-status metrics |

These datasets are designed for downstream reporting and investigation.

## 8. Kafka Streaming Pipeline

The streaming component captures claim-status events.

### Event flow

1. Claim-status records are available in MySQL.
2. A Python producer publishes events to the Kafka topic.
3. Kafka stores and distributes the events.
4. A Python consumer reads the events.
5. The consumer writes the consumed events to ADLS Gen2.
6. Databricks processes the arriving files using Structured Streaming with available-now processing.
7. Processed events contribute to the streaming Bronze, Silver and Gold datasets.

### Kafka topics

- `insuresight.claim-status-events`
- `insuresight.claim-status-events-dlq`

The dead-letter topic provides a destination for events that cannot be processed normally.

### Important architectural decision

The Kafka broker runs locally in Ubuntu WSL, while Databricks Free Edition runs in the cloud.

A cloud-hosted Databricks workspace cannot use `localhost:9092` to reach a Kafka broker running on the developer's computer.

The Python consumer therefore bridges Kafka and ADLS. Databricks reads the resulting files from cloud storage.

This is an integration workaround for the development environment, not a claim that Databricks is directly consuming from the local Kafka broker.

## 9. Airflow Orchestration

Apache Airflow is used to coordinate the pipeline workflow.

The project DAG is:

`insuresight_end_to_end_pipeline`

Its intended responsibilities include:

- Triggering Azure Data Factory ingestion.
- Coordinating Databricks batch processing.
- Coordinating Databricks streaming processing.
- Defining task dependencies.
- Providing a central view of workflow execution.

The DAG is maintained in the repository under:

`orchestration/airflow/insuresight_pipeline.py`

## 10. Data Quality and Leakage Detection

The platform introduces business and data-quality checks around insurance records.

Examples include:

| Scenario | Detection objective |
|---|---|
| Duplicate claim | Identify repeated claim records |
| Duplicate payment reference | Highlight repeated transaction references |
| Payment overage | Compare payment amount against approved assessment amount |
| Missing assessment | Identify claims without an associated assessment |
| Failed payment | Identify unsuccessful payment transactions |
| Late status event | Identify status events arriving later than expected |

These checks help identify records requiring investigation.

A flagged record is an indicator for review, not proof of fraud.

## 11. Important Design Decisions

### Why use a medallion architecture?

Separating raw, cleaned and business-ready datasets makes transformations easier to manage and troubleshoot.

### Why use Delta Lake?

Delta tables provide transactional reliability and support operations such as updates, deletes, merges and time travel.

### Why use incremental ingestion?

Incremental ingestion reduces unnecessary data movement and avoids repeatedly loading unchanged source records.

### Why use Kafka?

Kafka separates event producers from consumers and provides a durable event-streaming layer for claim-status updates.

### Why use ADLS as the streaming bridge?

The local Kafka broker cannot be directly reached from the cloud-hosted Databricks Free Edition workspace. ADLS provides a shared cloud-accessible handoff point.

### Why use Airflow?

Airflow provides centralized workflow coordination, task dependencies and execution visibility across pipeline components.

## 12. Repository Structure

```text
InsureSight/
├── .github/
│   └── workflows/
├── databricks/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   ├── streaming/
│   └── README.md
├── docs/
│   ├── architecture.md
│   ├── business_requirements.md
│   ├── data_dictionary.md
│   ├── data_quality_rules.md
│   ├── databricks_medallion.md
│   ├── deployment_guide.md
│   ├── ingestion_and_orchestration.md
│   ├── project_walkthrough.md
│   ├── streaming_architecture.md
│   └── testing_strategy.md
├── ingestion/
│   ├── adf/
│   └── python/
├── orchestration/
│   └── airflow/
├── source/
│   ├── data_generator/
│   └── schema/
├── streaming/
├── tests/
├── .gitignore
└── README.md
