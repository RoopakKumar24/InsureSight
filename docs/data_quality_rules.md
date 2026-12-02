# InsureSight — Data Quality Rules

## 1. Objective

Data quality validation ensures that insurance records are accurate, complete, consistent and suitable for downstream analytical processing.

InsureSight applies data-quality checks to identify records requiring investigation.

## 2. Data Quality Rules

| Rule ID | Rule | Description |
|---|---|---|
| DQ01 | Missing Primary Key | Identify records with missing primary identifiers |
| DQ02 | Duplicate Claims | Identify duplicate claim numbers |
| DQ03 | Duplicate Payments | Identify repeated payment transaction references |
| DQ04 | Payment Overpayment | Identify successful payments exceeding approved amounts |
| DQ05 | Missing Assessment | Identify claims without associated assessments |
| DQ06 | Policy Validity | Identify incidents outside policy coverage periods |
| DQ07 | Settlement Delay | Identify claims settled more than 30 days after submission |

## 3. Rule Details

### DQ01 — Missing Primary Key

Identify records where the primary identifier is null.

These records cannot reliably participate in downstream joins and reconciliation.

### DQ02 — Duplicate Claims

Identify repeated business claim numbers.

Duplicate claim records can lead to incorrect claim counts and financial reporting.

### DQ03 — Duplicate Payment References

Identify payment transactions sharing the same transaction reference.

Repeated references require investigation to determine whether a payment was duplicated.

### DQ04 — Potential Payment Overpayment

Calculate:

Payment Variance = Successful Payment Amount − Approved Claim Amount

A positive variance is flagged for investigation.

### DQ05 — Missing Assessment

Identify claims without an associated claim assessment.

Missing assessments can indicate incomplete processing or missing source records.

### DQ06 — Policy Validity

Compare the incident date with the policy coverage period.

An incident outside the policy period is flagged.

### DQ07 — Settlement Delay

Calculate:

Settlement Days = Settlement Date − Submission Date

Claims exceeding 30 days are flagged for review.

## 4. Data Quality Results

The intended centralized results table is:

`workspace.quarantine.dq_results`

It records data-quality findings for investigation.

## 5. Investigation Approach

Data-quality findings are indicators, not automatic conclusions.

Business users should review the underlying claim, policy, assessment and payment records before deciding on corrective action.

## 6. Important Considerations

- Null primary keys should retain enough source metadata to identify individual records.
- Duplicate detection should use the correct business key.
- Payment reconciliation should consider successful transactions rather than all payment attempts.
- Late-arriving records may require reprocessing.
- Data-quality rules should be repeatable and auditable.

