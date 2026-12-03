import random
import uuid
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import mysql.connector
from dotenv import load_dotenv

from config import (
    DB_CONFIG,
    CUSTOMER_COUNT,
    POLICY_COUNT,
    CLAIM_COUNT,
    RANDOM_SEED,
)

random.seed(RANDOM_SEED)

RUN_ID = uuid.uuid4().hex[:10].upper()
TODAY = date.today()

FIRST_NAMES = [
    "James", "John", "Robert", "Michael", "William",
    "David", "Mary", "Patricia", "Jennifer", "Linda"
]
LAST_NAMES = [
    "Smith", "Johnson", "Brown", "Taylor", "Wilson",
    "Anderson", "Thomas", "Jackson", "White", "Harris"
]
CITIES = [
    ("Chennai", "Tamil Nadu"),
    ("Coimbatore", "Tamil Nadu"),
    ("Bengaluru", "Karnataka"),
    ("Hyderabad", "Telangana"),
    ("Mumbai", "Maharashtra"),
]
POLICY_TYPES = ["AUTO", "HOME", "PROPERTY"]
CLAIM_TYPES = ["COLLISION", "FIRE", "THEFT", "WATER_DAMAGE"]
STATUSES = ["SUBMITTED", "UNDER_REVIEW", "APPROVED", "SETTLED", "REJECTED"]


def money(low, high):
    return Decimal(str(round(random.uniform(low, high), 2)))


def random_date(start, end):
    return start + timedelta(days=random.randint(0, (end - start).days))


def insert_many(cursor, sql, rows):
    if rows:
        cursor.executemany(sql, rows)


def main():
    connection = mysql.connector.connect(**DB_CONFIG)
    cursor = connection.cursor()

    customer_ids = []
    policy_ids = []
    claim_records = []

    try:
        print(f"Starting InsureSight generation. Run ID: {RUN_ID}")

        # 1. Customers
        customer_rows = []
        for i in range(CUSTOMER_COUNT):
            first = random.choice(FIRST_NAMES)
            last = random.choice(LAST_NAMES)
            city, state = random.choice(CITIES)

            customer_rows.append((
                first,
                last,
                f"{first.lower()}.{last.lower()}.{RUN_ID}.{i}@example.com",
                f"+1-555-{random.randint(100,999)}-{random.randint(1000,9999)}",
                random_date(date(1960, 1, 1), date(2000, 1, 1)),
                random.choice(["Male", "Female", "Other"]),
                city,
                state,
                "USA",
                "ACTIVE",
            ))

        insert_many(cursor, """
            INSERT INTO customers
            (first_name, last_name, email, phone, date_of_birth,
             gender, city, state, country, customer_status)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """, customer_rows)

        cursor.execute(
            "SELECT customer_id FROM customers WHERE email LIKE %s",
            (f"%.{RUN_ID}.%@example.com",)
        )
        customer_ids = [row[0] for row in cursor.fetchall()]

        # 2. Policies
        policy_rows = []
        for i in range(POLICY_COUNT):
            customer_id = random.choice(customer_ids)
            start = random_date(date(2022, 1, 1), TODAY)
            end = start + timedelta(days=365)

            policy_rows.append((
                f"POL-{RUN_ID}-{i:05d}",
                customer_id,
                random.choice(POLICY_TYPES),
                start,
                end,
                money(500, 5000),
                money(10000, 500000),
                "ACTIVE" if end >= TODAY else "EXPIRED",
            ))

        insert_many(cursor, """
            INSERT INTO policies
            (policy_number, customer_id, policy_type, policy_start_date,
             policy_end_date, premium_amount, coverage_amount, policy_status)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
        """, policy_rows)

        cursor.execute(
            "SELECT policy_id FROM policies WHERE policy_number LIKE %s",
            (f"POL-{RUN_ID}-%",)
        )
        policy_ids = [row[0] for row in cursor.fetchall()]

        # 3. Claims
        claim_rows = []
        for i in range(CLAIM_COUNT):
            policy_id = random.choice(policy_ids)
            incident = random_date(date(2023, 1, 1), TODAY - timedelta(days=10))
            submitted = incident + timedelta(days=random.randint(1, 15))
            amount = money(1000, 50000)

            claim_rows.append((
                f"CLM-{RUN_ID}-{i:05d}",
                policy_id,
                incident,
                submitted,
                random.choice(CLAIM_TYPES),
                amount,
                random.choice(STATUSES),
                "Synthetic insurance claim for portfolio testing",
            ))

        insert_many(cursor, """
            INSERT INTO claims
            (claim_number, policy_id, incident_date, claim_submission_date,
             claim_type, claim_amount, claim_status, incident_description)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
        """, claim_rows)

        cursor.execute(
            "SELECT claim_id, claim_amount FROM claims WHERE claim_number LIKE %s",
            (f"CLM-{RUN_ID}-%",)
        )
        claim_records = cursor.fetchall()

        # 4. Assessments. Deliberately leave some claims without assessments.
        assessment_rows = []
        for claim_id, amount in claim_records:
            if random.random() < 0.08:
                continue

            assessed = amount * Decimal("0.90")
            approved = assessed * Decimal("0.90")

            assessment_rows.append((
                claim_id,
                f"ASSESSOR-{random.randint(1,20):03d}",
                TODAY - timedelta(days=random.randint(1, 60)),
                assessed,
                approved,
                "COMPLETED",
                "Synthetic assessment",
            ))

        insert_many(cursor, """
            INSERT INTO claim_assessments
            (claim_id, assessor_id, assessment_date, assessed_amount,
             approved_amount, assessment_status, assessment_notes)
            VALUES (%s,%s,%s,%s,%s,%s,%s)
        """, assessment_rows)

        # 5. Payments
        payment_rows = []
        duplicate_transaction_ref = f"DUP-TXN-{RUN_ID}"

        for index, (claim_id, amount) in enumerate(claim_records):
            if random.random() < 0.30:
                continue

            payment_amount = amount * Decimal("0.70")
            status = random.choice(["SUCCESS", "SUCCESS", "FAILED"])
            transaction_ref = f"TXN-{RUN_ID}-{index:05d}"

            # Deliberately create duplicate transaction references.
            if index in (2, 3):
                transaction_ref = duplicate_transaction_ref

            # Deliberately inject an overpayment.
            if index == 4:
                payment_amount = amount * Decimal("1.25")

            payment_rows.append((
                f"PAY-{RUN_ID}-{index:05d}",
                claim_id,
                payment_amount,
                TODAY - timedelta(days=random.randint(1, 30)),
                random.choice(["BANK_TRANSFER", "CHECK", "CARD"]),
                status,
                transaction_ref,
            ))

        insert_many(cursor, """
            INSERT INTO claim_payments
            (payment_reference, claim_id, payment_amount, payment_date,
             payment_method, payment_status, transaction_reference)
            VALUES (%s,%s,%s,%s,%s,%s,%s)
        """, payment_rows)

        # 6. Status history, including deliberately late-arriving events.
        history_rows = []
        for index, (claim_id, amount) in enumerate(claim_records):
            effective = datetime.now() - timedelta(
                days=random.randint(1, 30)
            )

            created = effective
            if index == 5:
                effective -= timedelta(days=15)
                created = datetime.now()

            history_rows.append((
                claim_id,
                "SUBMITTED",
                "UNDER_REVIEW",
                "Synthetic claim status update",
                "INSURESIGHT_GENERATOR",
                effective,
            ))

        insert_many(cursor, """
            INSERT INTO claim_status_history
            (claim_id, previous_status, new_status, status_reason,
             changed_by, effective_timestamp)
            VALUES (%s,%s,%s,%s,%s,%s)
        """, history_rows)

        # 7. Anomaly catalogue (idempotent by anomaly_code).
        anomaly_rows = [
            ("DUPLICATE_TRANSACTION_REFERENCE",
             "Multiple payments share a transaction reference"),
            ("PAYMENT_OVERAGE",
             "Payment amount exceeds the associated claim amount"),
            ("MISSING_ASSESSMENT",
             "Claim has no associated assessment"),
            ("FAILED_PAYMENT",
             "Payment has failed status"),
            ("LATE_STATUS_EVENT",
             "Status event was created after its effective timestamp"),
        ]

        cursor.executemany("""
            INSERT INTO anomaly_injection_log
            (anomaly_code, description)
            VALUES (%s,%s)
            ON DUPLICATE KEY UPDATE description = VALUES(description)
        """, anomaly_rows)

        connection.commit()

        print("\nGENERATION COMPLETE")
        print(f"Run ID: {RUN_ID}")
        print(f"Customers inserted: {len(customer_ids)}")
        print(f"Policies inserted: {len(policy_ids)}")
        print(f"Claims inserted: {len(claim_records)}")
        print(f"Assessments inserted: {len(assessment_rows)}")
        print(f"Payments inserted: {len(payment_rows)}")
        print(f"Status events inserted: {len(history_rows)}")
        print("Anomaly catalogue updated.")

    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()
        connection.close()


if __name__ == "__main__":
    main()
