# InsureSight Kafka Streaming

## Architecture

MySQL / Python Producer
        |
        v
Local Kafka Broker (KRaft)
        |
        v
Claim Status Events Topic
        |
        v
Python Consumer
        |
        v
ADLS Gen2
        |
        v
Databricks Structured Streaming

## Components

- producer.py: Kafka event producer
- mysql_kafka_producer.py: MySQL-based event producer
- consumer.py: Kafka consumer
- adls_consumer.py: Consumer that writes events to ADLS

## Kafka Configuration

- Local broker: localhost:9092
- Main topic: insuresight.claim-status-events
- Dead-letter topic: insuresight.claim-status-events-dlq
- Partition count: 3
- Replication factor: 1

## Important

The local Kafka broker is not directly accessed by Databricks Free Edition.
A Python consumer bridges Kafka events into ADLS.
Databricks processes the resulting files using available-now micro-batches.

Credentials must be supplied through environment variables.
Never commit .env files or secrets.
