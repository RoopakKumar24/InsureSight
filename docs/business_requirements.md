# InsureSight — Business Requirements Document

## 1. Business Objective

Build a centralized insurance claims intelligence platform that consolidates operational data and identifies potential financial leakage and data-quality issues.

The platform should provide reliable, structured and analytical datasets to support insurance claims monitoring and investigation.

## 2. Business Background

Insurance companies maintain information across multiple operational entities:

- Customers
- Insurance policies
- Claims
- Claim assessments
- Claim payments
- Claim status history

When these datasets are maintained separately, it becomes difficult to reconcile payments, monitor claim settlement timelines and identify inconsistent records.

InsureSight aims to bring this information together into a unified analytical platform.

## 3. Functional Requirements

| ID | Requirement | Description |
|---|---|---|
| FR01 | Customer ingestion | Ingest customer information from MySQL |
| FR02 | Policy ingestion | Ingest insurance policy information |
| FR03 | Claims ingestion | Ingest insurance claim records |
| FR04 | Assessment ingestion | Ingest claim assessment information |
| FR05 | Payment ingestion | Ingest payment transaction records |
| FR06 | Status ingestion | Ingest claim-status history |
| FR07 | Duplicate detection | Identify duplicate claims and payment references |
| FR08 | Payment reconciliation | Compare successful payments with approved claim amounts |
| FR09 | Data-quality validation | Identify missing assessments and policy mismatches |
| FR10 | Analytics | Provide datasets for claim, leakage and settlement analysis |

## 4. Non-functional Requirements

### 4.1 Reliability
Pipelines should support retries and recovery from failures.

### 4.2 Idempotency
Reprocessing the same batch or event should not create duplicate business records.

### 4.3 Scalability
The processing architecture should support increasing data volumes.

### 4.4 Data Quality
Invalid and inconsistent records should be identifiable and available for investigation.

### 4.5 Auditability
Ingestion and processing activity should be traceable.

### 4.6 Security
Credentials should be stored securely and excluded from source control.

### 4.7 Maintainability
Components should be modular, understandable and testable.

## 5. Business Rules

### BR01 — Payment Reconciliation

Payment variance is calculated as:

Successful Payment Amount − Approved Claim Amount

A positive variance indicates a potential overpayment that requires investigation.

### BR02 — Duplicate Payment Detection

Repeated payment transaction references should be flagged for investigation.

### BR03 — Duplicate Claim Detection

Duplicate claim identifiers or claim numbers should be identified according to the available business keys.

### BR04 — Missing Assessment

Claims without an associated assessment should be flagged.

### BR05 — Policy Validity

The claim incident date should fall within the policy coverage period.

### BR06 — Settlement Delay

Claims settled more than 30 days after submission should be identified for review.

## 6. Expected Analytical Outputs

The platform produces datasets for:

1. Claims 360 view
2. Payment reconciliation
3. Claim leakage investigation
4. Settlement analytics
5. Claim-status metrics
6. Current claim status

## 7. Scope and Limitations

The project focuses on data engineering, data quality, reconciliation and analytical outputs.

Potential leakage indicators are generated for human investigation. They do not automatically establish fraud or authorize payment recovery.

