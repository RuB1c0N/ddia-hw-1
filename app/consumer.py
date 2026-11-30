import json
import logging
import os
from time import monotonic, sleep

from confluent_kafka import Consumer, KafkaException, TopicPartition

from .common import BOOTSTRAP, GROUP, deliver, producer, shutdown
from .sink import Sink


class PoisonEvent(ValueError):
    pass


def handle(event: dict, delay: float) -> None:
    sleep(delay)
    if event["payload"].get("poison", False):
        raise PoisonEvent("payload.poison=true")


def process(message, sink: Sink, pod: int, delay: float, dlt) -> None:
    event = json.loads(message.value())
    for attempt in range(1, 4):
        try:
            handle(event, delay)
        except PoisonEvent as error:
            logging.error("poison consumer=%s event_id=%s attempt=%s/3 error=%s",
                          pod, event["event_id"], attempt, error)
        else:
            inserted = sink.save(event, pod, message.topic(), message.partition(), message.offset())
            logging.info("sink consumer=%s partition=%s offset=%s seq=%s inserted=%s",
                         pod, message.partition(), message.offset(), event["seq"], inserted)
            return
    headers = [
        ("error", b"PoisonEvent: payload.poison=true"),
        ("source_topic", message.topic().encode()),
        ("source_partition", str(message.partition()).encode()),
        ("source_offset", str(message.offset()).encode()),
    ]
    deliver(dlt, "events.dlt", message.value(), message.key(), headers)
    logging.info("dlt acknowledged consumer=%s partition=%s offset=%s",
                 pod, message.partition(), message.offset())


def main() -> None:
    stopped = shutdown()
    pod = int(os.environ["CONSUMER_ID"])
    delay = int(os.getenv("PROCESSING_DELAY_MS", "40")) / 1000
    commit_every = int(os.getenv("COMMIT_EVERY", "20"))
    if pod not in (1, 2, 3) or delay < 0 or commit_every < 1:
        raise ValueError("invalid consumer settings")
    sink = Sink()
    dlt = producer(f"dlt-{pod}")
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "client.id": f"consumer-{pod}",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "allow.auto.create.topics": False,
        "partition.assignment.strategy": "range",
        "session.timeout.ms": 6000,
        "heartbeat.interval.ms": 2000,
        "max.poll.interval.ms": 300000,
    })
    pending: dict[tuple[str, int], int] = {}

    def commit(partitions=None) -> None:
        keys = set(pending) if partitions is None else {(p.topic, p.partition) for p in partitions}
        offsets = [TopicPartition(topic, partition, pending[topic, partition])
                   for topic, partition in keys if (topic, partition) in pending]
        if not offsets:
            return
        try:
            results = consumer.commit(offsets=offsets, asynchronous=False)
            for result in results:
                if result.error:
                    raise KafkaException(result.error)
            logging.info("committed consumer=%s offsets=%s", pod,
                         [(p.partition, p.offset) for p in results])
        except KafkaException:
            logging.exception("commit failed consumer=%s; processed events may be replayed", pod)
        else:
            for position in offsets:
                pending.pop((position.topic, position.partition), None)

    def revoke(client, partitions) -> None:
        logging.info("revoke consumer=%s partitions=%s", pod, [p.partition for p in partitions])
        commit(partitions)
        for position in partitions:
            pending.pop((position.topic, position.partition), None)

    def lost(client, partitions) -> None:
        logging.warning("lost consumer=%s partitions=%s", pod, [p.partition for p in partitions])
        for position in partitions:
            pending.pop((position.topic, position.partition), None)

    def assign(client, partitions) -> None:
        offsets = client.committed(partitions, timeout=15)
        logging.info("assigned consumer=%s resume=%s (-1001 means earliest)", pod,
                     [(p.partition, p.offset) for p in offsets])

    consumer.subscribe(["events"], on_assign=assign, on_revoke=revoke, on_lost=lost)
    count = 0
    last_commit = monotonic()
    try:
        while not stopped.is_set():
            message = consumer.poll(0.5)
            if message is not None:
                if message.error():
                    logging.error("poll consumer=%s error=%s", pod, message.error())
                    continue
                process(message, sink, pod, delay, dlt)
                pending[message.topic(), message.partition()] = message.offset() + 1
                count += 1
            if count >= commit_every or monotonic() - last_commit >= 2:
                commit()
                count = 0
                last_commit = monotonic()
    finally:
        commit()
        consumer.close()
        dlt.flush(30)
        sink.close()


if __name__ == "__main__":
    main()
