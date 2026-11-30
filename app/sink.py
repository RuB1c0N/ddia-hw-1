import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4


class Sink:
    def __init__(self, path: str | None = None):
        path = path or os.getenv("SINK_PATH", "/data/events.sqlite")
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path, timeout=30)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS generated (
                id INTEGER PRIMARY KEY,
                event_id TEXT NOT NULL UNIQUE,
                producer_id INTEGER NOT NULL,
                user_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                body TEXT NOT NULL,
                delivered INTEGER NOT NULL DEFAULT 0,
                UNIQUE(user_id, seq)
            );
            CREATE TABLE IF NOT EXISTS processed (
                id INTEGER PRIMARY KEY,
                event_id TEXT NOT NULL UNIQUE,
                user_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                consumer_id INTEGER NOT NULL,
                topic TEXT NOT NULL,
                partition INTEGER NOT NULL,
                offset INTEGER NOT NULL,
                processed_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS counters (
                name TEXT PRIMARY KEY,
                value INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO counters VALUES ('duplicates', 0);
        """)

    def next_event(self, producer_id: int, users: int) -> dict:
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            pending = self.db.execute(
                "SELECT body FROM generated WHERE producer_id=? AND delivered=0 ORDER BY id LIMIT 1",
                (producer_id,),
            ).fetchone()
            if pending:
                return json.loads(pending["body"])
            count = self.db.execute(
                "SELECT COUNT(*) FROM generated WHERE producer_id=?", (producer_id,)
            ).fetchone()[0]
            user_id = f"p{producer_id}-u{count % users + 1}"
            seq = self.db.execute(
                "SELECT COALESCE(MAX(seq), 0)+1 FROM generated WHERE user_id=?", (user_id,)
            ).fetchone()[0]
            event = {
                "event_id": str(uuid4()),
                "user_id": user_id,
                "type": ("page_view", "add_to_cart", "purchase")[count % 3],
                "seq": seq,
                "produced_at": datetime.now(timezone.utc).isoformat(),
                "payload": {"poison": (count + 1) % 50 == 0},
            }
            self.db.execute(
                "INSERT INTO generated(event_id,producer_id,user_id,seq,body) VALUES (?,?,?,?,?)",
                (event["event_id"], producer_id, user_id, seq, json.dumps(event)),
            )
            return event

    def delivered(self, event_id: str) -> None:
        with self.db:
            self.db.execute("UPDATE generated SET delivered=1 WHERE event_id=?", (event_id,))

    def save(self, event: dict, consumer_id: int, topic: str, partition: int, offset: int) -> bool:
        with self.db:
            cursor = self.db.execute("""
                INSERT INTO processed(event_id,user_id,seq,consumer_id,topic,partition,offset,processed_at)
                VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING
            """, (event["event_id"], event["user_id"], event["seq"], consumer_id,
                  topic, partition, offset, datetime.now(timezone.utc).isoformat()))
            inserted = cursor.rowcount == 1
            if not inserted:
                self.db.execute("UPDATE counters SET value=value+1 WHERE name='duplicates'")
            return inserted

    def close(self) -> None:
        self.db.close()
