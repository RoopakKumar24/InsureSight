
import json
import os
import getpass
from datetime import datetime, date
from pathlib import Path

import mysql.connector
from confluent_kafka import Producer


# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

MYSQL_CONFIG = {
    "host": "127.0.0.1",
    "port": 3306,
    "user": "insuresight_user",
    "database": "insuresight"
}

KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092"
}

TOPIC = "insuresight.claim-status-events"

BATCH_SIZE = 1000

STATE_DIR = Path.home() / "insuresight" / "streaming" / "state"
WATERMARK_FILE = STATE_DIR / "claim_status_watermark.json"


# --------------------------------------------------
# WATERMARK MANAGEMENT
# --------------------------------------------------

def load_watermark():
    if not WATERMARK_FILE.exists():
        return 0

    with open(WATERMARK_FILE, "r") as file:
        state = json.load(file)

    return int(state["last_history_id"])


def save_watermark(history_id):
    STATE_DIR.mkdir(parents=True, exist_ok=True)

    temporary_file = WATERMARK_FILE.with_suffix(".tmp")

    with open(temporary_file, "w") as file:
        json.dump(
            {"last_history_id": history_id},
            file
        )

    os.replace(temporary_file, WATERMARK_FILE)


# --------------------------------------------------
# MYSQL EXTRACTION
# --------------------------------------------------

def fetch_claim_events(last_history_id, password):

    connection = mysql.connector.connect(
        **MYSQL_CONFIG,
        password=password
    )

    try:
        cursor = connection.cursor(dictionary=True)

        query = """
            SELECT
                history_id,
                claim_id,
                previous_status,
                new_status,
                status_reason,
                changed_by,
                effective_timestamp,
                created_at,
                updated_at
            FROM claim_status_history
            WHERE history_id > %s
            ORDER BY history_id
            LIMIT %s
        """

        cursor.execute(query, (last_history_id, BATCH_SIZE))

        records = cursor.fetchall()

        cursor.close()

        return records

    finally:
        connection.close()


# --------------------------------------------------
# JSON SERIALIZATION
# --------------------------------------------------

def serialize_event(record):

    event = {}

    for key, value in record.items():

        if isinstance(value, (datetime, date)):
            event[key] = value.isoformat()

        else:
            event[key] = value

    event["event_id"] = f"claim-status-{record['history_id']}"

    event["source_system"] = "insuresight_mysql"

    return event


# --------------------------------------------------
# KAFKA DELIVERY TRACKING
# --------------------------------------------------

def delivery_report(err, message):

    if err:
        delivery_results.append(False)

        print(f"Delivery failed: {err}")

    else:
        delivery_results.append(True)

        print(
            f"Published event | "
            f"Claim ID: {message.key().decode()} | "
            f"Partition: {message.partition()} | "
            f"Offset: {message.offset()}"
        )


# --------------------------------------------------
# MAIN EXECUTION
# --------------------------------------------------

def main():

    password = getpass.getpass("MySQL password: ")

    last_history_id = load_watermark()

    print(f"\nCurrent watermark: {last_history_id}")

    records = fetch_claim_events(
        last_history_id,
        password
    )

    if not records:
        print("No new claim-status records found.")
        return

    print(f"Records extracted from MySQL: {len(records)}")

    producer = Producer(KAFKA_CONFIG)

    global delivery_results
    delivery_results = []

    last_published_id = last_history_id

    for record in records:

        event = serialize_event(record)

        producer.produce(
            topic=TOPIC,
            key=str(record["claim_id"]),
            value=json.dumps(event),
            callback=delivery_report
        )

        producer.poll(0)

        last_published_id = record["history_id"]

    remaining = producer.flush(30)

    if remaining > 0:
        print(f"{remaining} messages remain undelivered.")
        print("Watermark not advanced. Safe to retry.")
        return

    if len(delivery_results) != len(records):
        print("Delivery confirmations incomplete. Watermark not advanced.")
        return

    if not all(delivery_results):
        print("One or more messages failed. Watermark not advanced.")
        return

    save_watermark(last_published_id)

    print("\n--------------------------------")
    print("MYSQL TO KAFKA COMPLETED")
    print("--------------------------------")
    print(f"Records published: {len(records)}")
    print(f"Previous watermark: {last_history_id}")
    print(f"New watermark: {last_published_id}")


if __name__ == "__main__":
    main()
