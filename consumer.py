"""Consume transactions, evaluate fraud rules, and persist flagged events."""

import json
import logging
import math
import os
import signal
import time
from datetime import datetime
from typing import Any

import psycopg
from kafka import KafkaConsumer
from kafka.errors import KafkaError, NoBrokersAvailable
from kafka.structs import OffsetAndMetadata, TopicPartition
from psycopg.types.json import Jsonb

from fraud_detector import FraudDetector


TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "fraud-detector-v1")
POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN",
    "postgresql://fraud_user:fraud_password@localhost:5432/fraud_detection",
)
WINDOW_SECONDS = 10.0
MAX_TRANSACTIONS_PER_WINDOW = 3
HIGH_VALUE_THRESHOLD = 10_000.0
RETRY_SECONDS = float(os.getenv("CONNECTION_RETRY_SECONDS", "3"))

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
LOGGER = logging.getLogger(__name__)
RUNNING = True


CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS fraudulent_transactions (
    transaction_id       TEXT PRIMARY KEY,
    account_id           TEXT NOT NULL,
    amount               DOUBLE PRECISION NOT NULL,
    currency             VARCHAR(3) NOT NULL,
    transaction_timestamp TIMESTAMPTZ NOT NULL,
    location             VARCHAR(2) NOT NULL,
    fraud_reasons        TEXT[] NOT NULL,
    detected_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    kafka_partition      INTEGER NOT NULL,
    kafka_offset         BIGINT NOT NULL,
    raw_event            JSONB NOT NULL,
    UNIQUE (kafka_partition, kafka_offset)
);
"""

CREATE_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_fraud_account_timestamp
    ON fraudulent_transactions (account_id, transaction_timestamp DESC);
"""

INSERT_FRAUD_SQL = """
INSERT INTO fraudulent_transactions (
    transaction_id,
    account_id,
    amount,
    currency,
    transaction_timestamp,
    location,
    fraud_reasons,
    kafka_partition,
    kafka_offset,
    raw_event
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT DO NOTHING;
"""


class FraudStore:
    """Keep a reusable PostgreSQL connection and retry interrupted writes."""

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self.connection: psycopg.Connection[Any] | None = None

    def connect(self) -> None:
        while RUNNING and self.connection is None:
            try:
                connection = psycopg.connect(
                    self.dsn,
                    autocommit=True,
                    connect_timeout=5,
                )
                connection.execute(CREATE_TABLE_SQL)
                connection.execute(CREATE_INDEX_SQL)
                self.connection = connection
                LOGGER.info("Connected to PostgreSQL and verified fraud table")
            except psycopg.Error as error:
                LOGGER.warning("PostgreSQL is not ready (%s); retrying", error)
                time.sleep(RETRY_SECONDS)

    def write_fraud(
        self,
        transaction: dict[str, Any],
        reasons: list[str],
        partition: int,
        offset: int,
    ) -> None:
        parameters = (
            transaction["transaction_id"],
            transaction["account_id"],
            float(transaction["amount"]),
            transaction["currency"],
            transaction["timestamp"],
            transaction["location"],
            reasons,
            partition,
            offset,
            Jsonb(transaction),
        )

        while RUNNING:
            self.connect()
            if self.connection is None:
                break
            try:
                self.connection.execute(INSERT_FRAUD_SQL, parameters)
                return
            except psycopg.Error as error:
                LOGGER.warning("Fraud insert failed (%s); reconnecting", error)
                self.close()
                time.sleep(RETRY_SECONDS)

        raise RuntimeError("Stopped before the fraud record could be persisted")

    def close(self) -> None:
        if self.connection is not None:
            self.connection.close()
            self.connection = None


def connect_consumer() -> KafkaConsumer:
    """Wait for Kafka and return a manually committed consumer."""
    while RUNNING:
        try:
            consumer = KafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
                group_id=CONSUMER_GROUP,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                key_deserializer=lambda value: value.decode("utf-8") if value else None,
                max_poll_records=100,
                session_timeout_ms=10_000,
            )
            LOGGER.info("Connected to Kafka at %s; listening on %s", BOOTSTRAP_SERVERS, TOPIC)
            return consumer
        except (NoBrokersAvailable, KafkaError) as error:
            LOGGER.warning("Kafka is not ready (%s); retrying", error)
            time.sleep(RETRY_SECONDS)
    raise RuntimeError("Consumer stopped before Kafka became available")


def deserialize_and_validate_transaction(value: bytes) -> dict[str, Any]:
    """Reject malformed poison messages without taking down the daemon."""
    transaction: Any = json.loads(value.decode("utf-8"))
    if not isinstance(transaction, dict):
        raise ValueError("message value must be a JSON object")

    required = {
        "transaction_id",
        "account_id",
        "amount",
        "currency",
        "timestamp",
        "location",
    }
    missing = required.difference(transaction)
    if missing:
        raise ValueError(f"missing fields: {sorted(missing)}")

    amount = float(transaction["amount"])
    if not math.isfinite(amount):
        raise ValueError("amount must be finite")
    if not str(transaction["transaction_id"]) or not str(transaction["account_id"]):
        raise ValueError("transaction_id and account_id must not be empty")
    if len(str(transaction["currency"])) != 3:
        raise ValueError("currency must be a three-character code")
    if len(str(transaction["location"])) != 2:
        raise ValueError("location must be a two-character country code")

    event_time = datetime.fromisoformat(str(transaction["timestamp"]).replace("Z", "+00:00"))
    if event_time.tzinfo is None:
        raise ValueError("timestamp must include a timezone")
    return transaction


def stop(_signum: int, _frame: object) -> None:
    global RUNNING
    RUNNING = False
    LOGGER.info("Shutdown requested")


def consume_until_disconnected(
    consumer: KafkaConsumer,
    store: FraudStore,
    detector: FraudDetector,
) -> None:
    while RUNNING:
        batches = consumer.poll(timeout_ms=1_000)
        for messages in batches.values():
            for message in messages:
                try:
                    transaction = deserialize_and_validate_transaction(message.value)
                    reasons = detector.detect(transaction)
                    if reasons:
                        LOGGER.warning(
                            "FRAUD reasons=%s transaction=%s",
                            reasons,
                            json.dumps(transaction, separators=(",", ":")),
                        )
                        store.write_fraud(
                            transaction,
                            reasons,
                            message.partition,
                            message.offset,
                        )
                except (TypeError, ValueError, KeyError) as error:
                    LOGGER.error(
                        "Skipping invalid event partition=%s offset=%s: %s",
                        message.partition,
                        message.offset,
                        error,
                    )

                # Commit only after a fraud record is persisted (or a poison event
                # is deliberately skipped), providing at-least-once processing.
                topic_partition = TopicPartition(message.topic, message.partition)
                consumer.commit(
                    offsets={
                        topic_partition: OffsetAndMetadata(message.offset + 1, "",-1)
                        
                    }
                )


def main() -> None:
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    detector = FraudDetector(
        high_value_threshold=HIGH_VALUE_THRESHOLD,
        max_transactions=MAX_TRANSACTIONS_PER_WINDOW,
        window_seconds=WINDOW_SECONDS,
    )
    store = FraudStore(POSTGRES_DSN)

    try:
        store.connect()
        while RUNNING:
            consumer: KafkaConsumer | None = None
            try:
                consumer = connect_consumer()
                consume_until_disconnected(consumer, store, detector)
            except KafkaError as error:
                LOGGER.warning("Kafka connection interrupted (%s); reconnecting", error)
                time.sleep(RETRY_SECONDS)
            finally:
                if consumer is not None:
                    consumer.close(autocommit=False)
    finally:
        store.close()
        LOGGER.info("Consumer stopped")


if __name__ == "__main__":
    main()
