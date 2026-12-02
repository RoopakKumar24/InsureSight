
import json
import os
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer, KafkaException
from azure.identity import ClientSecretCredential
from azure.storage.filedatalake import DataLakeServiceClient


# -----------------------------------------
# CONFIGURATION
# -----------------------------------------

KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "insuresight-adls-consumer-v1",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
}

SOURCE_TOPIC = "insuresight.claim-status-events"
DLQ_TOPIC = "insuresight.claim-status-events-dlq"

STORAGE_ACCOUNT = os.environ["AZURE_STORAGE_ACCOUNT"]
FILESYSTEM = os.environ["AZURE_STORAGE_FILESYSTEM"]

TENANT_ID = os.environ["AZURE_TENANT_ID"]
CLIENT_ID = os.environ["AZURE_CLIENT_ID"]
CLIENT_SECRET = os.environ["AZURE_CLIENT_SECRET"]


# -----------------------------------------
# AZURE AUTHENTICATION
# -----------------------------------------

credential = ClientSecretCredential(
    tenant_id=TENANT_ID,
    client_id=CLIENT_ID,
    client_secret=CLIENT_SECRET
)

service_client = DataLakeServiceClient(
    account_url=f"https://{STORAGE_ACCOUNT}.dfs.core.windows.net",
    credential=credential
)

filesystem_client = service_client.get_file_system_client(
    file_system=FILESYSTEM
)


# -----------------------------------------
# KAFKA PRODUCER FOR DEAD LETTER QUEUE
# -----------------------------------------

dlq_producer = Producer({
    "bootstrap.servers": "localhost:9092"
})


def publish_to_dlq(raw_value, reason):
    result = {"success": False}

    def callback(error, message):
        result["success"] = error is None

        if error:
            print(f"DLQ delivery failed: {error}")

    dlq_message = {
        "error_reason": reason,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "original_message": raw_value.decode("utf-8", errors="replace")
    }

    dlq_producer.produce(
        topic=DLQ_TOPIC,
        value=json.dumps(dlq_message),
        callback=callback
    )

    remaining = dlq_producer.flush(30)

    return remaining == 0 and result["success"]


# -----------------------------------------
# EVENT VALIDATION
# -----------------------------------------

def validate_event(event):

    required_fields = [
        "event_id",
        "history_id",
        "claim_id",
        "new_status",
        "effective_timestamp"
    ]

    for field in required_fields:
        if field not in event or event[field] is None:
            raise ValueError(f"Missing required field: {field}")

    if not isinstance(event["history_id"], int):
        raise ValueError("history_id must be an integer")

    if not isinstance(event["claim_id"], int):
        raise ValueError("claim_id must be an integer")


# -----------------------------------------
# WRITE EVENT TO ADLS
# -----------------------------------------

def write_to_adls(event):

    event_id = event["event_id"]

    # Deterministic path makes retries idempotent.
    file_path = (
        f"streaming/claim_status_events/"
        f"{event_id}.json"
    )

    file_client = filesystem_client.get_file_client(file_path)

    payload = json.dumps(
        event,
        ensure_ascii=False,
        indent=2
    )

    file_client.upload_data(
        payload,
        overwrite=True
    )

    print(f"Saved to ADLS: {file_path}")


# -----------------------------------------
# MAIN CONSUMER
# -----------------------------------------

def main():

    consumer = Consumer(KAFKA_CONFIG)

    consumer.subscribe([SOURCE_TOPIC])

    print("InsureSight ADLS consumer started.")

    processed = 0

    try:

        while True:

            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                raise KafkaException(message.error())

            raw_value = message.value()

            try:

                event = json.loads(raw_value.decode("utf-8"))

                validate_event(event)

                # Persist first.
                write_to_adls(event)

                # Commit only after ADLS confirms the write.
                consumer.commit(
                    message=message,
                    asynchronous=False
                )

                processed += 1

                print(
                    f"Successfully processed event "
                    f"{event['event_id']} | "
                    f"Claim {event['claim_id']} | "
                    f"Count {processed}"
                )

            except (ValueError, KeyError, UnicodeDecodeError) as error:

                print(f"Invalid event: {error}")

                # Do not commit unless DLQ publishing succeeds.
                if publish_to_dlq(raw_value, str(error)):

                    consumer.commit(
                        message=message,
                        asynchronous=False
                    )

                    print("Invalid event routed to DLQ.")

                else:
                    print("DLQ failed. Original offset not committed.")
                    break

            except Exception as error:

                print(f"Processing/storage failure: {error}")
                print("Original Kafka offset not committed.")
                break

    except KeyboardInterrupt:
        print("\nConsumer stopping.")

    finally:
        consumer.close()
        dlq_producer.flush(30)


if __name__ == "__main__":
    main()
