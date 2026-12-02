# InsureSight — Data Dictionary

## 1. Overview

The InsureSight source database is MySQL. It contains six primary operational tables representing customers, insurance policies, claims, assessments, payments and claim-status history.

## 2. Entity Relationship Overview

```text
customers
   |
   | customer_id
   |
policies
   |
   | policy_id
   |
claims
   |
   | claim_id
   |
   +------------------+
   |                  |
claim_assessments  claim_payments

claims
   |
   | claim_id
   |
claim_status_history
```

## 3. Source Tables

### 3.1 customers

**Purpose:** Stores insurance customer information.

| Column | Data Type | Description |
|---|---|---|
| customer_id | BIGINT | Customer identifier; primary key |
| Other columns | As defined in MySQL | Customer attributes |
| updated_at | DATETIME(3) | Last modification timestamp |

### 3.2 policies

**Purpose:** Stores insurance policy information.

| Column | Data Type | Description |
|---|---|---|
| policy_id | BIGINT | Policy identifier; primary key |
| customer_id | BIGINT | Customer reference |
| premium | DECIMAL(18,2) | Policy premium |
| coverage_amount | DECIMAL(18,2) | Coverage amount |
| start_date | DATE | Policy start date |
| end_date | DATE | Policy expiry date |
| updated_at | DATETIME(3) | Last modification timestamp |

### 3.3 claims

**Purpose:** Stores insurance claim records.

| Column | Data Type | Description |
|---|---|---|
| claim_id | BIGINT | Claim identifier; primary key |
| policy_id | BIGINT | Policy reference |
| incident_date | DATE | Date of incident |
| submission_date | DATE | Date claim was submitted |
| claim_amount | DECIMAL(18,2) | Requested claim amount |
| updated_at | DATETIME(3) | Last modification timestamp |

### 3.4 claim_assessments

**Purpose:** Stores claim assessment information.

| Column | Data Type | Description |
|---|---|---|
| assessment_id | BIGINT | Assessment identifier; primary key |
| claim_id | BIGINT | Claim reference |
| assessment_date | DATE | Assessment date |
| assessed_amount | DECIMAL(18,2) | Assessed claim amount |
| approved_amount | DECIMAL(18,2) | Approved claim amount |
| updated_at | DATETIME(3) | Last modification timestamp |

### 3.5 claim_payments

**Purpose:** Stores payment transactions associated with claims.

| Column | Data Type | Description |
|---|---|---|
| payment_id | BIGINT | Payment identifier; primary key |
| claim_id | BIGINT | Claim reference |
| payment_amount | DECIMAL(18,2) | Payment amount |
| payment_date | DATE | Payment date |
| updated_at | DATETIME(3) | Last modification timestamp |

### 3.6 claim_status_history

**Purpose:** Maintains the historical status changes of insurance claims.

| Column | Data Type | Description |
|---|---|---|
| history_id | BIGINT | Status-history identifier; primary key |
| claim_id | BIGINT | Claim reference |
| previous_status | VARCHAR(30) | Previous claim status |
| new_status | VARCHAR(30) | New claim status |
| status_reason | VARCHAR(500) | Reason for status change |
| changed_by | VARCHAR(100) | User or system that changed the status |
| effective_timestamp | DATETIME(3) | When the status became effective |
| created_at | DATETIME(3) | Record creation timestamp |
| updated_at | DATETIME(3) | Last modification timestamp |

## 4. Primary Keys

| Table | Primary Key |
|---|---|
| customers | customer_id |
| policies | policy_id |
| claims | claim_id |
| claim_assessments | assessment_id |
| claim_payments | payment_id |
| claim_status_history | history_id |

## 5. Relationships

- One customer can have multiple policies.
- One policy can have multiple claims.
- One claim can have multiple assessments.
- One claim can have multiple payment transactions.
- One claim can have multiple status-history records.

## 6. Incremental Processing Column

All six source tables contain an `updated_at` column.

ADF uses this column for incremental extraction by comparing source modification timestamps with stored watermarks.

## 7. Important Note

This document describes the principal fields currently used by the InsureSight processing logic. The complete column definitions should be verified against the actual MySQL `SHOW CREATE TABLE` output before treating this document as the authoritative physical schema.