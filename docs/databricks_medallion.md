# InsureSight — Databricks Medallion Architecture

## 1. Overview

Databricks processes insurance data using PySpark, Spark SQL and Delta Lake.

The architecture follows three layers:

- Bronze
- Silver
- Gold

## 2. Bronze Layer

Catalog and schema:

`workspace.bronze`

### Tables

- customers
- policies
- claims
- claim_assessments
- claim_payments
- claim_status_history
- processed_batches
- claim_status_events_stream

### Responsibilities

- Store ingested source data.
- Retain source metadata.
- Track ingestion timestamps.
- Support incremental processing.
- Maintain the streaming event history.

Metadata includes:

- `_source_system`
- `_source_file`
- `_ingestion_timestamp`

## 3. Silver Layer

Catalog and schema:

`workspace.silver`

### Tables

- customers
- policies
- claims
- claim_assessments
- claim_payments
- claim_status_history
- claim_status_events_stream

### Responsibilities

- Standardize data types.
- Validate primary keys.
- Identify duplicate records.
- Quarantine invalid records.
- Retain the latest valid record according to the implemented deduplication logic.
- Prepare clean data for analytical processing.

## 4. Quarantine Layer

Catalog and schema:

`workspace.quarantine`

This layer stores invalid records and data-quality findings for investigation.

The design separates records requiring attention from clean analytical datasets.

## 5. Gold Layer

Catalog and schema:

`workspace.gold`

### Analytical Tables

| Table | Purpose |
|---|---|
| claims_360 | Consolidated claim-level view |
| payment_reconciliation | Approved amount versus successful payments |
| claim_leakage | Potential leakage indicators |
| settlement_analytics | Claim settlement analysis |
| claim_status_metrics | Claim-status reporting |
| claim_current_status | Latest known status per claim |

### Claims 360

Combines customer, policy, claim, assessment, payment and status information.

### Payment Reconciliation

Compares successful payment totals with approved claim amounts.

### Claim Leakage

Identifies potential issues requiring further investigation.

### Settlement Analytics

Analyzes claim settlement timelines.

### Claim Current Status

Maintains the latest known status for each claim using effective timestamp and history identifier ordering.

## 6. Delta Lake Features

The project uses Delta Lake capabilities including:

- ACID transactions
- Delta MERGE
- Incremental updates
- Streaming checkpoints
- Managed Delta tables

## 7. Incremental Processing

New and changed records are processed using Delta MERGE.

The source record is compared with the existing record, and updates are applied according to the source update timestamp.

## 8. Streaming Processing

Claim-status events are processed through streaming Bronze and Silver tables.

The Gold current-status table is updated from the available Silver event history.

## 9. Design Considerations

- Bronze retains ingestion history.
- Silver provides standardized records.
- Gold serves analytical use cases.
- Quarantine separates invalid records.
- Processing checkpoints support streaming recovery.

