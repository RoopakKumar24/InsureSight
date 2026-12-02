# InsureSight — Insurance Claims Intelligence & Leakage Detection Platform

## 1. Project Overview

InsureSight is an end-to-end Data Engineering project designed to build an insurance claims intelligence platform using batch and event-driven data ingestion.

The platform consolidates customer, policy, claims, assessment, payment and claim-status information from operational data sources. It transforms raw data into curated analytical datasets and identifies potential payment leakage and data-quality issues for investigation.

## 2. Business Problem

Insurance data is distributed across multiple operational systems. This makes it difficult to identify:

- Duplicate claims
- Duplicate payment transactions
- Potential claim overpayments
- Claims without assessments
- Claims outside policy coverage periods
- Delayed claim settlements
- Inconsistent or late-arriving claim-status events

InsureSight addresses these problems through a centralized data platform.

## 3. Architecture

### Batch Processing

MySQL → Azure Data Factory → Azure Data Lake Storage Gen2 → Databricks → Delta Lake Bronze/Silver/Gold

### Streaming Processing

MySQL claim-status history → Python Kafka producer → Apache Kafka → Python consumer → ADLS Gen2 → Databricks → Streaming Bronze/Silver/Gold

### Orchestration

Apache Airflow coordinates Azure Data Factory and Databricks notebook execution.

## 4. Technology Stack

| Area | Technology |
|---|---|
| Source Database | MySQL 8 |
| Programming | Python |
| Batch Ingestion | Azure Data Factory |
| Data Lake | Azure Data Lake Storage Gen2 |
| Distributed Processing | Apache Spark / PySpark |
| Lakehouse | Delta Lake |
| Analytics | Databricks |
| Streaming | Apache Kafka |
| Orchestration | Apache Airflow |
| Automated Testing | PyTest |
| CI | GitHub Actions |
| Version Control | Git / GitHub |

## 5. Source Data Model

The operational source contains six principal tables:

1. customers
2. policies
3. claims
4. claim_assessments
5. claim_payments
6. claim_status_history

Synthetic insurance data is used to exercise the platform and introduce controlled data-quality scenarios.

## 6. Medallion Architecture

### Bronze Layer
- Raw source ingestion
- Source metadata
- Batch and streaming event storage

### Silver Layer
- Data type standardization
- Invalid-record handling
- Primary-key deduplication
- Cleaned and structured data

### Gold Layer
- Claims 360 analytical dataset
- Payment reconciliation
- Claim leakage analysis
- Settlement analytics
- Claim-status metrics
- Current claim status

## 7. Data Quality and Business Rules

The platform includes checks for:

- Missing primary keys
- Duplicate claim numbers
- Duplicate payment transaction references
- Potential payment overages
- Claims without assessments
- Incidents outside policy coverage
- Delayed settlements

Potential leakage indicators are intended for investigation and do not automatically establish fraud.

## 8. Streaming Design

Local Apache Kafka publishes claim-status events. A Python consumer validates and persists events to ADLS Gen2. Databricks processes these files through an available-now streaming workflow.

The ADLS bridge is used because the Databricks Free Edition environment is separate from the local Kafka broker.

## 9. Orchestration

Apache Airflow triggers and monitors the ADF incremental ingestion pipeline and Databricks notebook executions.

## 10. Environment

The project was developed using:

- Azure Free Trial resources
- Databricks Free Edition
- Ubuntu WSL
- Local Apache Kafka

The streaming implementation uses Kafka-to-ADLS ingestion followed by Databricks available-now processing. It is not a continuously connected Kafka-to-Databricks stream.

## 11. Project Objectives

- Implement end-to-end batch data ingestion.
- Build incremental ingestion with watermarks.
- Implement a Bronze, Silver and Gold data architecture.
- Process claim-status events using Kafka.
- Build insurance payment reconciliation datasets.
- Orchestrate pipelines using Airflow.
- Introduce automated testing and data-quality validation.
- Demonstrate practical Data Engineering design decisions.

## 12. Documentation

Detailed documentation is maintained in the `docs/` directory.

