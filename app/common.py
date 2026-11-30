import logging
import os
import signal
from datetime import datetime, timezone
from threading import Event

from confluent_kafka import KafkaException, Producer


BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
GROUP = "events-processor"


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def shutdown() -> Event:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    stopped = Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stopped.set())
    return stopped


def producer(client_id: str) -> Producer:
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": client_id,
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 15000,
        "request.timeout.ms": 3000,
        "linger.ms": 0,
        "sticky.partitioning.linger.ms": 0,
        "allow.auto.create.topics": False,
        "error_cb": lambda error: logging.error("kafka client=%s error=%s", client_id, error),
    })


def deliver(client: Producer, topic: str, value: bytes, key: bytes | None, headers=None):
    result = []
    client.produce(topic, value=value, key=key, headers=headers,
                   on_delivery=lambda error, message: result.append((error, message)))
    while not result:
        client.poll(0.1)
    error, message = result[0]
    if error is not None:
        raise KafkaException(error)
    return message
