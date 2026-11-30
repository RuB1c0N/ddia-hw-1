import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from time import sleep


ROOT = Path(__file__).resolve().parent
PRODUCERS = [f"producer-{pod}" for pod in (1, 2, 3)]
CONSUMERS = [f"consumer-{pod}" for pod in (1, 2, 3)]


class Experiment:
    def __init__(self, name: str, key_mode: str):
        self.directory = ROOT / "artifacts" / name
        self.directory.mkdir(parents=True, exist_ok=True)
        self.project = f"ddia-hw3-{name}-{datetime.now(timezone.utc):%Y%m%d%H%M%S}"
        self.env = {**os.environ, "KEY_MODE": key_mode, "COMPOSE_ANSI": "never", "COMPOSE_PROGRESS": "plain"}
        self.transcript = self.directory / "commands.log"
        self.transcript.write_text("", encoding="utf-8")

    def note(self, text: str) -> None:
        line = f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} {text}\n"
        print(line, end="", flush=True)
        with self.transcript.open("a", encoding="utf-8") as stream:
            stream.write(line)

    def run(self, *args: str, timeout: int = 180) -> str:
        command = ["docker", "compose", "-p", self.project, *args]
        self.note("$ " + " ".join(command))
        result = subprocess.run(command, cwd=ROOT, env=self.env, capture_output=True,
                                text=True, encoding="utf-8", errors="replace", timeout=timeout)
        with self.transcript.open("a", encoding="utf-8") as stream:
            stream.write(result.stdout + result.stderr + f"\nexit_code={result.returncode}\n")
        if result.returncode:
            raise RuntimeError((result.stdout + result.stderr)[-5000:])
        return result.stdout

    def capture(self, label: str, *args: str) -> str:
        text = self.run(*args)
        (self.directory / f"{label}.txt").write_text(text, encoding="utf-8")
        return text

    def verify(self, label: str) -> dict:
        output = self.capture(label, "run", "--rm", "--no-deps", "verify", "python", "-m", "app.verify", "--wait", "120")
        result = json.loads(output.strip().splitlines()[-1])
        self.note(f"{label} {json.dumps(result, sort_keys=True)}")
        assert result["ok"] and result["missing"] == 0 and result["pending_publish"] == 0
        return result

    def start(self) -> None:
        self.run("up", "-d", "--no-build")
        sleep(15)

    def finish(self) -> None:
        self.capture("consumers", "logs", "--no-color", *CONSUMERS)
        self.capture("producers", "logs", "--no-color", *PRODUCERS)
        self.capture("brokers", "logs", "--no-color", "kafka-1", "kafka-2", "kafka-3")
        self.run("down", "--timeout", "30")


def consumer_failure() -> None:
    experiment = Experiment("consumer", "user_id")
    experiment.note("Hypothesis: SIGKILL loses the uncommitted progress, another member resumes at the last committed offset; sink deduplicates replays, no events are lost.")
    try:
        experiment.start()
        experiment.capture("before", "exec", "-T", "kafka-1", "/opt/kafka/bin/kafka-consumer-groups.sh",
                           "--bootstrap-server", "kafka-1:19092", "--describe", "--group", "events-processor")
        experiment.run("kill", "-s", "SIGKILL", "consumer-1")
        sleep(15)
        experiment.capture("after", "exec", "-T", "kafka-1", "/opt/kafka/bin/kafka-consumer-groups.sh",
                           "--bootstrap-server", "kafka-1:19092", "--describe", "--group", "events-processor")
        experiment.run("start", "consumer-1")
        sleep(10)
        experiment.run("stop", *PRODUCERS)
        result = experiment.verify("verify")
        assert result["duplicates"] > 0 and result["order_violations"] == 0
    finally:
        experiment.finish()


def broker_failure() -> None:
    experiment = Experiment("brokers", "user_id")
    experiment.note("Hypothesis: with one broker down ISR=2 permits acks=all; with two down writes stop at min ISR=2 and the combined KRaft quorum loses its majority; recovery drains the durable outbox without loss.")
    try:
        experiment.start()
        topic_args = ("/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka-1:19092", "--describe", "--topic", "events")
        experiment.capture("before", "exec", "-T", "kafka-1", *topic_args)
        experiment.run("stop", "kafka-3")
        sleep(10)
        experiment.capture("one-down", "exec", "-T", "kafka-1", *topic_args)
        experiment.run("stop", "kafka-2")
        sleep(22)
        experiment.capture("two-down", "ps", "-a")
        experiment.capture("outbox-during", "exec", "-T", "consumer-1", "python", "-c",
                           "from app.sink import Sink; s=Sink(); print(dict(s.db.execute('SELECT COUNT(*) generated,SUM(delivered) delivered,SUM(1-delivered) pending FROM generated').fetchone()))")
        experiment.run("start", "kafka-2", "kafka-3")
        sleep(25)
        experiment.capture("recovered", "exec", "-T", "kafka-1", *topic_args)
        experiment.run("start", *CONSUMERS)
        sleep(10)
        experiment.run("stop", *PRODUCERS)
        result = experiment.verify("verify")
        assert result["order_violations"] == 0
    finally:
        experiment.finish()


def key_comparison(key_mode: str) -> None:
    experiment = Experiment(f"key-{key_mode}", key_mode)
    experiment.note(f"Hypothesis: key mode {key_mode}; user_id keeps one user's records in a single partition; null keys distribute them among partitions, so independent consumers can write a lower seq later.")
    try:
        experiment.start()
        sleep(20)
        experiment.run("stop", *PRODUCERS)
        result = experiment.verify("verify")
        if key_mode == "user_id":
            assert result["order_violations"] == 0
        else:
            assert result["order_violations"] > 0
    finally:
        experiment.finish()


if __name__ == "__main__":
    consumer_failure()
    broker_failure()
    key_comparison("user_id")
    key_comparison("none")
