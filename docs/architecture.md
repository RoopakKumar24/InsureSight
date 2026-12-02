# InsureSight — System Architecture

## 1. Architecture Overview

InsureSight follows a hybrid batch and event-driven Data Engineering architecture.

The platform uses MySQL as its operational source, Azure Data Factory for batch ingestion, Azure Data Lake Storage Gen2 for storage, Databricks for distributed processing, Delta Lake for data management, Apache Kafka for event transport and Apache Airflow for orchestration.

## 2. High-Level Architecture

### Batch Data Flow

MySQL
  ↓
Azure Data Factory
  ↓
Azure Data Lake Storage Gen2
  ↓
Databricks
  ↓
Bronze Layer
  ↓
Silver Layer
  ↓
Gold Layer
  ↓
Business Analytics

### Streaming Data Flow

MySQL Claim Status History
  ↓
Python Kafka Producer
  ↓
Local Apache Kafka
  ↓
Python Kafka Consumer
  ↓
Azure Data Lake Storage Gen2
  ↓
Databricks
  ↓
Streaming Bronze
  ↓
Streaming Silver
  ↓
Streaming Gold

### Orchestration

Apache Airflow coordinates the batch ingestion and Databricks processing workflows.

## 3. Source System

MySQL contains six operational tables:

- customers
- policies
- claims
- claim_assessments
- claim_payments
- claim_status_history

Synthetic insurance records are used to test the ingestion and transformation pipelines.

## 4. Batch Ingestion Layer

Azure Data Factory extracts data from MySQL and writes it to ADLS Gen2.

Two ingestion patterns are implemented:

### Full Load

Extracts the complete contents of the source tables.

### Incremental Load

Uses the source table's updated_at timestamp and stored watermarks to extract records modified within the processing window.

Incremental files are stored separately from full-load files to support downstream processing.

## 5. Storage Layer

Azure Data Lake Storage Gen2 is used as the landing and integration storage layer.

The filesystem contains:

- Full-load data
- Incremental data
- Watermark metadata
- Streaming claim-status events

## 6. Processing Layer

Databricks processes ingested data using PySpark and Delta Lake.

### Bronze

Stores ingested source records with ingestion metadata.

### Silver

Applies data-type standardization, validation, deduplication and invalid-record handling.

### Gold

Produces business-oriented analytical datasets for claims, payments, leakage and settlement monitoring.

## 7. Streaming Layer

The streaming pipeline uses local Apache Kafka.

The Python producer reads new claim-status records from MySQL and publishes JSON events to Kafka.

The Python consumer validates events and writes them to ADLS Gen2. Kafka offsets are committed after successful persistence.

Databricks processes the landed files using its streaming capabilities and checkpoints.

The current implementation uses available-now processing rather than a continuously running Kafka-to-Databricks connection.

## 8. Orchestration Layer

Apache Airflow coordinates:

1. ADF incremental pipeline execution.
2. ADF pipeline monitoring.
3. Databricks batch notebook execution.
4. Databricks streaming notebook execution.
5. Pipeline completion monitoring.

## 9. Reliability and Processing Guarantees

The architecture uses:

- ADF watermarks for incremental extraction.
- A processing ledger for batch tracking.
- Delta MERGE for incremental Bronze processing.
- Kafka consumer groups and manual offset commits.
- Deterministic event filenames in ADLS.
- Databricks streaming checkpoints.
- PyTest for Python business-logic validation.

These mechanisms support replay and recovery, although they do not by themselves guarantee end-to-end exactly-once processing.

## 10. Environment Constraints

The project uses Azure Free Trial resources without converting the subscription to Pay-As-You-Go, Databricks Free Edition and local Apache Kafka on Ubuntu WSL.

Because local Kafka and Databricks run in separate environments, the Python consumer bridges Kafka events into ADLS Gen2.

## 11. Design Objective

The architecture demonstrates how batch ingestion, incremental processing, event transport, lakehouse transformations, orchestration and data-quality controls can work together in an insurance data platform.