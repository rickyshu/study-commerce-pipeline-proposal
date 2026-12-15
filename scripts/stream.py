"""Bounded local Kafka replay and PostgreSQL sink."""
import argparse
import hashlib
import json
import re
import time
from itertools import islice
from pathlib import Path

import psycopg
from kafka import KafkaProducer, KafkaConsumer
from psycopg.types.json import Jsonb
from events import ROOT, snapshot, convert

SERVER = "127.0.0.1:19092"


def send_file(db, producer, args, folder):
    meta = json.loads((folder / "manifest.json").read_text())
    print(json.dumps(dict(rows=meta["count"], invalid=meta["invalid"])), flush=True)
    key = (args.topic, args.batch, folder.name)
    with (folder / "events.jsonl").open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != meta["checksum"]:
            raise ValueError("snapshot damaged")
        f.seek(0)
        db.execute("""INSERT INTO progress(topic,batch,snapshot,checksum,total)
                   VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                   (*key, meta["checksum"], meta["count"]))
        end = 0
        while True:
            # Serialize senders for this snapshot. A crash rolls back progress.
            with db.transaction():
                start, checksum, total = db.execute("""SELECT confirmed,checksum,total FROM progress
                    WHERE topic=%s AND batch=%s AND snapshot=%s FOR UPDATE""", key).fetchone()
                if (checksum, total) != (meta["checksum"], meta["count"]):
                    raise ValueError("snapshot version changed")
                if start == total:
                    return
                if start != end:
                    f.seek(0)
                    for _ in range(start):
                        next(f)
                pending = []
                for line in islice(f, min(args.chunk, total-start)):
                    event = json.loads(line)["event"]
                    pending.append(producer.send(args.topic, key=event["invoice_no"].encode(),
                                                 value=json.dumps(event, allow_nan=False).encode()))
                    if args.rate:
                        time.sleep(1 / args.rate)
                if not pending:
                    raise ValueError("snapshot truncated")
                for ack in pending:
                    ack.get(timeout=60)
                end = start + len(pending)
                db.execute("""UPDATE progress SET confirmed=%s,updated_at=clock_timestamp()
                    WHERE topic=%s AND batch=%s AND snapshot=%s""", (end, *key))
            print("confirmed", end, flush=True)
            if args.pause_after and end >= args.pause_after:
                return


def decode(record):
    try:
        e = json.loads(record.value)
        if not isinstance(e, dict) or not all(isinstance(v, (str, type(None))) for v in e.values()):
            raise ValueError()
        canonical = convert([e["invoice_no"], e["stock_code"], e["description"], e["quantity"],
                             e["event_time"], e["unit_price"], None, e["country"]])
        if e != canonical or record.key != e["invoice_no"].encode():
            raise ValueError()
        reason = None
        if int(e["quantity"]) == 0 or (int(e["quantity"]) < 0) != e["invoice_no"].upper().startswith("C"):
            reason = "quantity_sign"
        elif float(e["unit_price"]) <= 0:
            reason = "nonpositive_price"
        return e["event_id"], Jsonb(e), reason
    except (ValueError, TypeError, KeyError, ArithmeticError):
        return None, Jsonb({"sha256": hashlib.sha256(record.value or b"").hexdigest()}), "invalid_message"


def save(db, records):
    receipts, valid = [], []
    for r in records:
        event_id, payload, reason = decode(r)
        receipts.append((r.topic, r.partition, r.offset, event_id, payload, reason))
        if reason is None:
            valid.append((r.topic, event_id, payload))
    with db.transaction(), db.cursor() as cur:
        cur.executemany("""INSERT INTO receipts(topic,part,pos,event_id,payload,reason)
                         VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""", receipts)
        if valid:
            cur.executemany("INSERT INTO events VALUES (%s,%s,%s) ON CONFLICT DO NOTHING", valid)


def consume(db, args):
    client = KafkaConsumer(args.topic, bootstrap_servers=SERVER, group_id="sink."+args.topic,
                           enable_auto_commit=False, auto_offset_reset="earliest")
    seen = 0
    try:
        while True:
            batches = client.poll(timeout_ms=10000, max_records=args.chunk)
            if not batches:
                if not client.assignment():
                    raise RuntimeError("No partition assignment")
                ends = client.end_offsets(client.assignment())
                if any(client.position(tp) < end for tp, end in ends.items()):
                    raise RuntimeError("Unread messages, retry")
                break
            records = [r for batch in batches.values() for r in batch]
            save(db, records)
            client.commit()
            seen += len(records)
            print("consumed", seen, flush=True)
            if args.pause_after and seen >= args.pause_after:
                break
    finally:
        client.close()


def report(db, topic):
    sql = """SELECT
      (SELECT coalesce(sum(confirmed),0)::bigint FROM progress WHERE topic=%s) AS confirmed,
      count(*) AS received, count(distinct event_id) AS unique_ids,
      count(*) FILTER (WHERE reason IS NOT NULL) AS rejected,
      (SELECT count(*) FROM events WHERE topic=%s) AS accepted_unique,
      (SELECT count(*) FROM conflicts WHERE topic=%s) AS conflicts
      FROM receipts WHERE topic=%s"""
    with db.cursor(row_factory=psycopg.rows.dict_row) as cur:
        print(json.dumps(dict(topic=topic, **cur.execute(sql, (topic,)*4).fetchone())))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["send", "consume", "report"])
    p.add_argument("files", nargs="*", type=Path)
    p.add_argument("--topic", default="retail.events.v1")
    p.add_argument("--batch", default="first")
    p.add_argument("--limit", type=int, default=10000, help="per workbook, 0 = all")
    p.add_argument("--chunk", type=int, default=500)
    p.add_argument("--rate", type=int, default=0)
    p.add_argument("--pause-after", type=int, default=0)
    a = p.parse_args()
    if min(a.limit, a.rate, a.pause_after) < 0 or a.chunk < 1 or not re.fullmatch(r"retail[.][a-z0-9.-]{1,100}", a.topic):
        p.error("invalid topic or range")
    password = (ROOT / ".env.stream").read_text().strip().split("=", 1)[1]
    with psycopg.connect(host="127.0.0.1", port=15432, dbname="retail", user="postgres",
                         password=password, autocommit=True) as db:
        db.execute(Path(__file__).with_name("schema.sql").read_text())
        if a.action == "send":
            producer = KafkaProducer(bootstrap_servers=SERVER, acks="all", enable_idempotence=True,
                                     max_in_flight_requests_per_connection=1, retries=5)
            try:
                for path in a.files or [ROOT / "data/Online Retail.xlsx"]:
                    send_file(db, producer, a, snapshot(path, a.limit))
            finally:
                producer.close(timeout=10)
        elif a.action == "consume":
            consume(db, a)
        report(db, a.topic)


if __name__ == "__main__":
    main()
