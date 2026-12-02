
import json
from datetime import datetime, timezone
from confluent_kafka import Producer

KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092"
}

TOPIC = "insuresight.claim-status-events"

producer = Producer(KAFKA_CONFIG)


def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(
            f"Delivered: topic={msg.topic()}, "
            f"partition={msg.partition()}, "
            f"offset={msg.offset()}"
        )


events = [
    {
        "event_id": "EVT-1001",
        "claim_id": 1001,
        "previous_status": "SUBMITTED",
        "new_status": "UNDER_REVIEW",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "claims_system"
    },
    {
        "event_id": "EVT-1002",
        "claim_id": 1001,
        "previous_status": "UNDER_REVIEW",
        "new_status": "APPROVED",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "claims_system"
    },
    {
        "event_id": "EVT-1003",
        "claim_id": 1002,
        "previous_status": "SUBMITTED",
        "new_status": "REJECTED",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "claims_system"
    }
]

for event in events:
    producer.produce(
        topic=TOPIC,
        key=str(event["claim_id"]),
        value=json.dumps(event),
        callback=delivery_report
    )

    producer.poll(0)

producer.flush(30)

print("Producer finished.")
