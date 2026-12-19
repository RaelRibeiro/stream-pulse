import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path


def parse(raw):
    event = json.loads(raw)
    if not isinstance(event, dict):
        raise ValueError("Object required")
    for key in ("id", "shop", "timestamp"):
        if not isinstance(event.get(key), str) or not event[key].strip() or len(event[key]) > 100:
            raise ValueError(key)
    if type(event.get("cents")) is not int or not 0 < event["cents"] <= 10**10:
        raise ValueError("cents")
    stamp = datetime.fromisoformat(event["timestamp"])
    if stamp.tzinfo is None:
        raise ValueError("Timezone required")
    return event["id"], event["shop"], stamp.astimezone(timezone.utc).isoformat(), event["cents"]


class Store:
    def __init__(self, db):
        self.db = db
        self.postgres = not isinstance(db, sqlite3.Connection)
        db.execute("CREATE TABLE IF NOT EXISTS sales(id text primary key, shop text, stamp text, cents bigint)")
        db.execute("CREATE TABLE IF NOT EXISTS rejects(raw text primary key, reason text)")
        db.commit()

    def execute(self, query, args):
        return self.db.execute(query.replace("?", "%s") if self.postgres else query, args)

    def write(self, raw):
        try:
            record = parse(raw)
        except (ValueError, OverflowError) as error:
            self.reject(raw, str(error))
            return "invalid"
        inserted = self.execute("INSERT INTO sales VALUES (?,?,?,?) ON CONFLICT(id) DO NOTHING", record)
        if inserted.rowcount:
            return "accepted"
        stored = self.execute("SELECT id,shop,stamp,cents FROM sales WHERE id=?", (record[0],)).fetchone()
        if tuple(stored) != record:
            self.reject(raw, "Conflicting event ID")
            return "conflict"
        return "duplicate"

    def reject(self, raw, reason):
        self.execute("INSERT INTO rejects VALUES (?,?) ON CONFLICT(raw) DO NOTHING", (raw, reason))

    def totals(self):
        return self.db.execute("SELECT shop, substr(stamp,1,13), count(*), sum(cents) FROM sales GROUP BY 1,2 ORDER BY 1,2").fetchall()


def consume():
    import psycopg
    from kafka import KafkaConsumer
    consumer = KafkaConsumer("sales", bootstrap_servers=os.environ["BROKERS"],
                             group_id="pulse-v1", enable_auto_commit=False, auto_offset_reset="earliest")
    try:
        with psycopg.connect(os.environ["PULSE_DB"]) as db:
            store = Store(db)
            while True:
                partitions = consumer.poll(timeout_ms=1000, max_records=500)
                if not partitions:
                    continue
                for records in partitions.values():
                    for message in records:
                        store.write((message.value or b"").decode("utf-8", errors="replace"))
                db.commit()
                consumer.commit()
    finally:
        consumer.close()


if __name__ == "__main__":
    if os.getenv("BROKERS"):
        consume()
    else:
        with sqlite3.connect(":memory:") as db:
            store = Store(db)
            for line in Path("sales.jsonl").read_text().splitlines():
                print(store.write(line))
            print(store.totals())
