import json
import logging
import os
from math import isfinite
from time import monotonic

from confluent_kafka import KafkaException

from .common import deliver, producer, shutdown
from .sink import Sink


def main() -> None:
    stopped = shutdown()
    pod = int(os.environ["PRODUCER_ID"])
    rate = float(os.getenv("EVENTS_PER_SECOND", "20"))
    users = int(os.getenv("USERS_PER_PRODUCER", "5"))
    mode = os.getenv("KEY_MODE", "user_id")
    if pod not in (1, 2, 3) or not isfinite(rate) or rate <= 0 or users < 1 or mode not in ("user_id", "none"):
        raise ValueError("invalid producer settings")
    sink = Sink()
    client = producer(f"producer-{pod}")
    logging.info("started producer=%s rate=%s key_mode=%s", pod, rate, mode)
    try:
        while not stopped.is_set():
            started = monotonic()
            event = sink.next_event(pod, users)
            key = event["user_id"].encode() if mode == "user_id" else None
            try:
                message = deliver(client, "events", json.dumps(event).encode(), key)
            except (KafkaException, BufferError):
                logging.exception("send failed producer=%s event_id=%s retained_in_outbox", pod, event["event_id"])
                stopped.wait(1)
                continue
            sink.delivered(event["event_id"])
            logging.info("delivered producer=%s user=%s seq=%s partition=%s offset=%s",
                         pod, event["user_id"], event["seq"], message.partition(), message.offset())
            stopped.wait(max(0, 1 / rate - (monotonic() - started)))
    finally:
        remaining = client.flush(30)
        logging.info("stopped producer=%s buffered=%s", pod, remaining)
        sink.close()
        if remaining:
            raise RuntimeError("flush incomplete; pending events remain in durable outbox")


if __name__ == "__main__":
    main()
