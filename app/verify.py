import argparse
import json
import os
from collections import defaultdict
from time import monotonic, sleep
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from .common import BOOTSTRAP, now
from .sink import Sink


def read_dlt(timeout: float = 30) -> list:
    client = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"verify-{uuid4()}",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "allow.auto.create.topics": False,
        "enable.partition.eof": True,
    })
    records = []
    try:
        metadata = client.list_topics("events.dlt", timeout=10).topics["events.dlt"]
        if metadata.error:
            raise KafkaException(metadata.error)
        positions = []
        ends = {}
        for partition in metadata.partitions:
            position = TopicPartition("events.dlt", partition)
            low, high = client.get_watermark_offsets(position, timeout=10)
            if low < high:
                positions.append(TopicPartition("events.dlt", partition, low))
                ends[partition] = high
        if positions:
            client.assign(positions)
        deadline = monotonic() + timeout
        while ends:
            if monotonic() >= deadline:
                raise TimeoutError(f"DLT snapshot incomplete, partitions={list(ends)}")
            message = client.poll(0.5)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(message.error())
            end = ends.get(message.partition())
            if end is None:
                continue
            if message.offset() < end:
                headers = {key: value.decode() for key, value in message.headers() or []}
                records.append((json.loads(message.value()), headers))
            if message.offset() + 1 >= end:
                del ends[message.partition()]
        return records
    finally:
        client.close()


def analyze(generated: list, processed: list, dlt: list, duplicates: int) -> dict:
    expected = {row["event_id"]: json.loads(row["body"]) for row in generated}
    actual = {row["event_id"]: row for row in processed}
    dead = {event["event_id"]: event for event, _ in dlt}
    accounted = actual.keys() | dead.keys()
    missing = expected.keys() - accounted
    unexpected = accounted - expected.keys()
    invalid = set(actual.keys() & dead.keys())
    for event_id, event in expected.items():
        target = dead if event["payload"]["poison"] else actual
        if event_id in accounted and event_id not in target:
            invalid.add(event_id)
        if event_id in accounted:
            row = target.get(event_id)
            if row is not None and (row["user_id"], row["seq"]) != (event["user_id"], event["seq"]):
                invalid.add(event_id)
    for event, headers in dlt:
        if not {"error", "source_topic", "source_partition", "source_offset"} <= headers.keys():
            invalid.add(event["event_id"])
    maximum = defaultdict(int)
    violations = defaultdict(int)
    for row in processed:
        user = row["user_id"]
        if row["seq"] < maximum[user]:
            violations[user] += 1
        maximum[user] = max(maximum[user], row["seq"])
    users = defaultdict(lambda: {"generated": 0, "sink": 0, "dlt": 0, "last_seq": 0, "missing": [], "order_violations": 0})
    sequences = defaultdict(set)
    for event_id, event in expected.items():
        user = users[event["user_id"]]
        user["generated"] += 1
        user["sink"] += event_id in actual
        user["dlt"] += event_id in dead
        user["last_seq"] = max(user["last_seq"], event["seq"])
        if event_id in accounted:
            sequences[event["user_id"]].add(event["seq"])
        user["order_violations"] = violations[event["user_id"]]
    for user_id, user in users.items():
        user["missing"] = sorted(set(range(1, user["last_seq"] + 1)) - sequences[user_id])
    missing_count = sum(len(user["missing"]) for user in users.values())
    return {
        "generated": len(expected),
        "sink": len(actual),
        "dlt": len(dead),
        "dlt_records": len(dlt),
        "duplicates": duplicates,
        "pending_publish": sum(not row["delivered"] for row in generated),
        "missing": missing_count,
        "unexpected": len(unexpected),
        "invalid": len(invalid),
        "order_violations": sum(violations.values()),
        "users": dict(sorted(users.items())),
        "ok": bool(expected) and not (missing or missing_count or unexpected or invalid) and all(row["delivered"] for row in generated),
    }


def main() -> None:
    print(f"{os.getenv('GITHUB_LOGIN', 'RuB1c0N')} {now()}", flush=True)
    parser = argparse.ArgumentParser()
    parser.add_argument("--wait", type=float, default=0)
    args = parser.parse_args()
    sink = Sink()
    deadline = monotonic() + args.wait
    try:
        while True:
            dlt = read_dlt()
            with sink.db:
                sink.db.execute("BEGIN")
                generated = list(sink.db.execute("SELECT * FROM generated ORDER BY id"))
                processed = list(sink.db.execute("SELECT * FROM processed ORDER BY id"))
                duplicates = sink.db.execute("SELECT value FROM counters WHERE name='duplicates'").fetchone()[0]
            result = analyze(generated, processed, dlt, duplicates)
            if result["ok"] or monotonic() >= deadline:
                break
            sleep(1)
        for user, values in result["users"].items():
            print(f"{user}: generated={values['generated']} sink={values['sink']} dlt={values['dlt']} "
                  f"missing={values['missing']} order_violations={values['order_violations']}")
        print(json.dumps({key: value for key, value in result.items() if key != "users"}, sort_keys=True))
        raise SystemExit(0 if result["ok"] else 1)
    finally:
        sink.close()


if __name__ == "__main__":
    main()
