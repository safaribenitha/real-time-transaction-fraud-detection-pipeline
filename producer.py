"""Continuously publish mock credit-card transactions to Kafka."""

import json
import logging
import os
import random
import signal
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable


TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
NORMAL_INTERVAL_SECONDS = float(os.getenv("NORMAL_INTERVAL_SECONDS", "1.0"))
SUSPICIOUS_BURST_PROBABILITY = float(
    os.getenv("SUSPICIOUS_BURST_PROBABILITY", "0.08")
)

COUNTRIES = ("US", "GB", "DE", "FR", "PL", "CA", "BR", "JP", "SG", "AU")
CURRENCIES = ("USD", "EUR", "GBP", "PLN", "CAD", "BRL", "JPY", "SGD", "AUD")
LOCATION_JUMP_PAIRS = (("US", "JP"), ("GB", "AU"), ("DE", "BR"), ("CA", "SG"))
ACCOUNT_IDS = tuple(f"acct_{number:05d}" for number in range(1, 501))

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
LOGGER = logging.getLogger(__name__)
RUNNING = True


def utc_timestamp() -> str:
    """Return an ISO-8601 UTC timestamp."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def make_transaction(
    *,
    account_id: str | None = None,
    amount: float | None = None,
    location: str | None = None,
    currency: str | None = None,
) -> dict[str, Any]:
    """Build one transaction matching the event contract."""
    return {
        "transaction_id": str(uuid.uuid4()),
        "account_id": account_id or random.choice(ACCOUNT_IDS),
        "amount": round(amount if amount is not None else random.uniform(2.0, 1500.0), 2),
        "currency": currency or random.choice(CURRENCIES),
        "timestamp": utc_timestamp(),
        "location": location or random.choice(COUNTRIES),
    }


def connect_producer() -> KafkaProducer:
    """Wait for Kafka and return a configured producer."""
    while RUNNING:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                key_serializer=lambda value: value.encode("utf-8"),
                acks="all",
                retries=10,
                linger_ms=20,
            )
            LOGGER.info("Connected to Kafka at %s", BOOTSTRAP_SERVERS)
            return producer
        except NoBrokersAvailable:
            LOGGER.warning("Kafka is not ready; retrying in 3 seconds")
            time.sleep(3)
    raise RuntimeError("Producer stopped before Kafka became available")


def publish(producer: KafkaProducer, transaction: dict[str, Any]) -> None:
    """Publish one event, keyed by account so account events retain their order."""
    future = producer.send(
        TOPIC,
        key=transaction["account_id"],
        value=transaction,
    )
    try:
        metadata = future.get(timeout=10)
        LOGGER.info(
            "sent type=transaction account=%s amount=%.2f location=%s partition=%s offset=%s",
            transaction["account_id"],
            transaction["amount"],
            transaction["location"],
            metadata.partition,
            metadata.offset,
        )
    except KafkaError:
        LOGGER.exception("Failed to publish transaction %s", transaction["transaction_id"])
        raise


def publish_high_value_burst(producer: KafkaProducer) -> None:
    """Send three high-value transactions for one account within five seconds."""
    account_id = random.choice(ACCOUNT_IDS)
    location = random.choice(COUNTRIES)
    currency = random.choice(CURRENCIES)
    LOGGER.warning("Injecting high-value burst for %s", account_id)
    for index in range(3):
        publish(
            producer,
            make_transaction(
                account_id=account_id,
                amount=random.uniform(7_500.0, 25_000.0),
                location=location,
                currency=currency,
            ),
        )
        if index < 2:
            time.sleep(random.uniform(0.25, 0.75))


def publish_location_jump(producer: KafkaProducer) -> None:
    """Send two near-simultaneous events for one account in distant countries."""
    account_id = random.choice(ACCOUNT_IDS)
    first_location, second_location = random.choice(LOCATION_JUMP_PAIRS)
    if random.choice((True, False)):
        first_location, second_location = second_location, first_location
    currency = random.choice(CURRENCIES)
    LOGGER.warning(
        "Injecting location jump for %s: %s -> %s",
        account_id,
        first_location,
        second_location,
    )
    publish(
        producer,
        make_transaction(
            account_id=account_id,
            location=first_location,
            currency=currency,
        ),
    )
    time.sleep(random.uniform(0.25, 1.0))
    publish(
        producer,
        make_transaction(
            account_id=account_id,
            location=second_location,
            currency=currency,
        ),
    )


def stop(_signum: int, _frame: object) -> None:
    global RUNNING
    RUNNING = False
    LOGGER.info("Shutdown requested")


def main() -> None:
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    producer = connect_producer()

    try:
        while RUNNING:
            if random.random() < SUSPICIOUS_BURST_PROBABILITY:
                random.choice((publish_high_value_burst, publish_location_jump))(producer)
            else:
                publish(producer, make_transaction())
            time.sleep(NORMAL_INTERVAL_SECONDS)
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)
        LOGGER.info("Producer stopped")


if __name__ == "__main__":
    main()
