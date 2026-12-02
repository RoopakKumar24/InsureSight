
import json
from confluent_kafka import Consumer, KafkaException

KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "insuresight-python-consumer-v1",
    "auto.offset.reset": "latest",
    "enable.auto.commit": False
}

TOPIC = "insuresight.claim-status-events"

consumer = Consumer(KAFKA_CONFIG)
consumer.subscribe([TOPIC])

print("Consumer started. Waiting for claim events...")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            raise KafkaException(msg.error())

        try:
            event = json.loads(msg.value().decode("utf-8"))

            print("\n--- CLAIM STATUS EVENT ---")
            print(f"Event ID: {event['event_id']}")
            print(f"Claim ID: {event['claim_id']}")
            print(f"Previous status: {event['previous_status']}")
            print(f"New status: {event['new_status']}")
            print(f"Timestamp: {event['effective_timestamp']}")
            print(f"Partition: {msg.partition()}")
            print(f"Offset: {msg.offset()}")

            # Commit only after successful processing
            consumer.commit(message=msg, asynchronous=False)

        except (ValueError, KeyError, UnicodeDecodeError) as error:
            print(f"Invalid event: {error}")
            # Do not commit this message here.
            # We'll implement a proper dead-letter queue later.

except KeyboardInterrupt:
    print("\nConsumer stopping...")

finally:
    consumer.close()
