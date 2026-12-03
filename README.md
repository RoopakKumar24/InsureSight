# InsureSight
### Insurance Claims Intelligence & Leakage Detection Platform

An end-to-end Data Engineering platform that integrates insurance claims data through batch and event-driven ingestion, processes it using a Lakehouse architecture, and produces analytical datasets to identify potential claims leakage and data-quality issues.

---

## 1. Project Overview

InsureSight is a production-style Data Engineering portfolio project built around a Property & Casualty insurance use case.

Insurance information is typically distributed across customer, policy, claims, assessment, payment and claim-status systems. InsureSight brings these datasets together into a centralized analytical platform.

The platform uses:

- MySQL for operational source data
- Azure Data Factory for batch ingestion
- Azure Data Lake Storage Gen2 for data storage
- Databricks, PySpark and Delta Lake for data transformation
- Apache Kafka for claim-status event ingestion
- Apache Airflow for orchestration

The resulting analytical datasets help identify potential payment leakage, reconciliation issues and operational delays for further investigation.

## 2. Business Problem

Insurance organizations need to reconcile information across multiple operational systems.

InsureSight focuses on identifying indicators such as:

- Duplicate claim records
- Duplicate payment transaction references
- Potential claim overpayments
- Claims without associated assessments
- Claims outside policy coverage periods
- Failed payments
- Delayed claim settlements
- Late-arriving claim-status events

These indicators support investigation and operational analysis. They do not independently establish fraud.

## 3. Solution Architecture

### High-level architecture

```mermaid
flowchart TD
    A[MySQL Operational Database]

    A --> B[Azure Data Factory]
    B --> C[ADLS Gen2 Landing]
    C --> D[Databricks Batch Processing]

    D --> E[Delta Bronze]
    E --> F[Delta Silver]
    F --> G[Delta Gold]

    A --> H[Python Kafka Producer]
    H --> I[Apache Kafka]
    I --> J[Python Consumer]
    J --> K[ADLS Gen2 Event Files]
    K --> L[Databricks Available-Now Processing]
    L --> E

    M[Apache Airflow] --> B
    M --> D
    M --> L
```

### Batch data pipeline

```text
MySQL
  |
  v
Azure Data Factory
  |
  v
ADLS Gen2 Landing
  |
  v
Databricks / PySpark
  |
  v
Delta Lake
  |
  +---- Bronze
  |
  +---- Silver
  |
  +---- Gold
```

The batch pipeline supports full and incremental ingestion of operational insurance data.

### Streaming data pipeline

```text
MySQL Claim Status History
  |
  v
Python Kafka Producer
  |
  v
Apache Kafka
  |
  v
Python Consumer
  |
  v
ADLS Gen2
  |
  v
Databricks Available-Now Processing
  |
  v
Streaming Bronze / Silver / Gold
```

The Kafka broker runs locally in Ubuntu WSL. A Python consumer bridges Kafka events into ADLS Gen2 because the Databricks Free Edition cloud environment cannot directly access the local Kafka broker.

Databricks processes the landed event files using an available-now streaming workflow. This is not a continuously connected Kafka-to-Databricks stream.

### Orchestration

Apache Airflow coordinates the ingestion and processing workflow, including Azure Data Factory and Databricks notebook execution.

## 4. Technology Stack

| Component | Technology |
|---|---|
| Source database | MySQL 8 |
| Programming language | Python |
| Batch ingestion | Azure Data Factory |
| Data lake | Azure Data Lake Storage Gen2 |
| Distributed processing | Apache Spark / PySpark |
| Lakehouse storage | Delta Lake |
| Data processing platform | Databricks |
| Event streaming | Apache Kafka |
| Orchestration | Apache Airflow |
| Version control | Git and GitHub |
| CI configuration | GitHub Actions |

## 5. Source Data Model

The MySQL operational database contains eight tables.

| Table | Purpose |
|---|---|
| customers | Customer information |
| policies | Insurance policy details |
| claims | Claim records and claim amounts |
| claim_assessments | Claim assessment and approval details |
| claim_payments | Payment transactions and payment status |
| claim_status_history | Claim-status event history |
| etl_watermarks | Incremental ingestion watermark management |
| anomaly_injection_log | Catalogue of synthetic anomaly scenarios |

Synthetic data is generated using Python to simulate insurance operations and controlled data-quality scenarios.

Schema:
`source/schema/insuresight_schema.sql`

Generator:
`source/data_generator/`

## 6. Lakehouse Architecture

InsureSight follows the Medallion Architecture using Delta Lake.

### Bronze Layer

- Ingest source datasets into Delta tables.
- Preserve raw source information.
- Support batch and streaming ingestion.
- Maintain data lineage and ingestion metadata.

### Silver Layer

- Standardize data types and structures.
- Apply data-cleaning rules.
- Handle invalid and duplicate records.
- Prepare structured datasets for analytical processing.

### Gold Layer

The analytical layer contains business-oriented datasets, including:

| Dataset | Purpose |
|---|---|
| Claims 360 | Consolidated claim-level analytical view |
| Payment Reconciliation | Compare claim amounts and payment activity |
| Claim Leakage | Identify potential claims leakage indicators |
| Settlement Analytics | Analyze settlement performance |
| Claim Status Metrics | Analyze claim-status activity |
| Current Claim Status | Maintain the latest processed claim status |

## 7. Data Quality and Business Rules

The platform is designed to identify:

- Missing identifiers
- Duplicate claim numbers
- Duplicate payment transaction references
- Payment amounts exceeding claim amounts
- Claims without assessments
- Claims outside policy coverage periods
- Failed payment transactions
- Delayed settlement activity
- Late-arriving status events

Potential anomalies are surfaced for human investigation rather than automatically classified as fraud.

## 8. Streaming Design Decisions

The streaming architecture uses a local Kafka broker and an ADLS bridge.

This design addresses an environment limitation: Databricks Free Edition runs in a separate cloud environment and cannot directly connect to a Kafka broker running on local Ubuntu WSL through `localhost`.

The Python consumer therefore reads Kafka events and writes them to ADLS Gen2. Databricks subsequently processes the landed files.

This demonstrates an important real-world engineering consideration: designing data movement across isolated execution environments.

## 9. Repository Structure

```text
InsureSight/
|
+-- source/
|   +-- schema/
|   |   +-- insuresight_schema.sql
|   |
|   +-- data_generator/
|       +-- config.py
|       +-- generate_data.py
|       +-- requirements.txt
|
+-- ingestion/
|   +-- adf/
|   |   +-- templates/
|   |   +-- README.md
|   |
|   +-- python/
|       +-- README.md
|       +-- requirements.txt
|
+-- databricks/
|   +-- bronze/
|   +-- silver/
|   +-- gold/
|   +-- streaming/
|   +-- README.md
|
+-- streaming/
|   +-- producer.py
|   +-- consumer.py
|   +-- mysql_kafka_producer.py
|   +-- adls_consumer.py
|   +-- README.md
|
+-- orchestration/
|   +-- airflow/
|       +-- insuresight_pipeline.py
|       +-- README.md
|
+-- docs/
|   +-- architecture.md
|   +-- business_requirements.md
|   +-- data_dictionary.md
|   +-- data_quality_rules.md
|   +-- databricks_medallion.md
|   +-- deployment_guide.md
|   +-- ingestion_and_orchestration.md
|   +-- streaming_architecture.md
|   +-- testing_strategy.md
|
+-- tests/
|   +-- unit/
|   +-- integration/
|   +-- data_quality/
|
+-- README.md
+-- .gitignore
```

## 10. Deployment Environment

The project was developed using:

- Ubuntu 24.04 through Windows Subsystem for Linux
- MySQL 8
- Azure Data Factory
- Azure Data Lake Storage Gen2
- Databricks Free Edition
- Local Apache Kafka in KRaft mode
- Apache Airflow
- GitHub

Configuration values and credentials are maintained outside version control. Refer to the relevant `.env.example` files for configuration templates.

Detailed setup instructions are maintained in `docs/deployment_guide.md`.

## 11. Engineering Objectives

This project demonstrates practical experience with:

1. Relational data modelling and SQL.
2. Full and incremental data ingestion.
3. Azure Data Factory pipeline development.
4. Data lake organization and storage.
5. PySpark transformations and Delta Lake.
6. Medallion architecture implementation.
7. Kafka producers, consumers and event processing.
8. Handling late-arriving events.
9. Workflow orchestration using Apache Airflow.
10. Insurance claims analytics and payment reconciliation.
11. Git-based source control and project documentation.

## 12. Documentation

Additional technical documentation is available in the `docs/` directory.

The repository contains separate documentation for architecture, business requirements, data modelling, ingestion, streaming, orchestration, deployment and data-quality rules.

---

**Project:** InsureSight  
**Domain:** Property & Casualty Insurance  
**Focus:** End-to-End Data Engineering  
**Repository:** GitHub
