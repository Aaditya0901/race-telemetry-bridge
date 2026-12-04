"""Simulated race telemetry with a durable edge queue.

The --offline-at/--offline-count flags simulate an unavailable uplink. The car
continues generating readings; the gateway stores them before attempting upload.
"""
import argparse
import json
import random
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path


def init_db(path):
    db = sqlite3.connect(path)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("CREATE TABLE IF NOT EXISTS readings (seq INTEGER PRIMARY KEY, payload TEXT NOT NULL, sent INTEGER NOT NULL DEFAULT 0)")
    db.commit()
    return db


def reading(car_id, seq, rng):
    return {
        "car_id": car_id,
        "seq": seq,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "lap": 1 + (seq - 1) // 20,
        "speed_kmh": round(max(0, 140 + rng.gauss(0, 18)), 1),
        "battery_temp_c": round(35 + seq * 0.12 + rng.gauss(0, 0.5), 1),
    }


class LocalTransport:
    def __init__(self, path):
        self.path = Path(path)

    def publish(self, topic, payload):
        with self.path.open("a", encoding="utf-8") as out:
            out.write(json.dumps({"topic": topic, "payload": payload}) + "\n")
            out.flush()


class AwsTransport:
    def __init__(self, args):
        from awscrt import mqtt
        from awsiot import mqtt_connection_builder

        self.mqtt = mqtt
        self.connection = mqtt_connection_builder.mtls_from_path(
            endpoint=args.endpoint, cert_filepath=args.cert,
            pri_key_filepath=args.key, ca_filepath=args.ca,
            client_id=args.car_id, clean_session=False,
            keep_alive_secs=30,
        )
        self.connection.connect().result(timeout=20)

    def publish(self, topic, payload):
        future, _ = self.connection.publish(
            topic=topic, payload=json.dumps(payload),
            qos=self.mqtt.QoS.AT_LEAST_ONCE,
        )
        future.result(timeout=15)

    def close(self):
        self.connection.disconnect().result(timeout=10)


def aws_sender(args, topic, network_allowed, stop):
    """Use a separate DB connection so MQTT stalls never block the producer."""
    db = init_db(args.db)
    transport = None
    try:
        while not stop.is_set():
            if not network_allowed.wait(timeout=0.2):
                continue
            if not db.execute("SELECT 1 FROM readings WHERE sent=0 LIMIT 1").fetchone():
                stop.wait(0.1)
                continue
            try:
                if transport is None:
                    transport = AwsTransport(args)
                delivered = drain(db, transport, topic)
                if delivered:
                    print(f"Uploaded {delivered}; queued={pending_count(db)}")
                else:
                    # A failed publish may leave the MQTT connection unusable.
                    try:
                        transport.close()
                    except Exception:
                        pass
                    transport = None
                    stop.wait(1)
            except Exception as exc:
                print(f"Uplink unavailable; retrying: {exc}")
                transport = None
                stop.wait(1)
    finally:
        if transport is not None:
            try:
                transport.close()
            except Exception:
                pass
        db.close()


def pending_count(db):
    return db.execute("SELECT COUNT(*) FROM readings WHERE sent=0").fetchone()[0]


def drain(db, transport, topic):
    delivered = 0
    for seq, raw in db.execute("SELECT seq, payload FROM readings WHERE sent=0 ORDER BY seq").fetchall():
        try:
            transport.publish(topic, json.loads(raw))
        except Exception as exc:
            print(f"Upload paused at seq={seq}: {exc}")
            break
        db.execute("UPDATE readings SET sent=1 WHERE seq=?", (seq,))
        db.commit()
        delivered += 1
    return delivered


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--car-id", default="formula-student-01")
    p.add_argument("--count", type=int, default=30)
    p.add_argument("--interval", type=float, default=0.2)
    p.add_argument("--offline-at", type=int, default=10)
    p.add_argument("--offline-count", type=int, default=10)
    p.add_argument("--db", default="edge.sqlite3")
    p.add_argument("--transport", choices=["local", "aws"], default="local")
    p.add_argument("--output", default="received.jsonl")
    p.add_argument("--endpoint")
    p.add_argument("--cert")
    p.add_argument("--key")
    p.add_argument("--ca")
    p.add_argument("--flush-timeout", type=float, default=30,
                   help="seconds to wait for the AWS queue after generation (default 30)")
    args = p.parse_args()
    if min(args.count, args.interval, args.offline_count, args.flush_timeout) < 0:
        p.error("count, interval, offline-count, and flush-timeout must be nonnegative")
    if args.transport == "aws" and not all([args.endpoint, args.cert, args.key, args.ca]):
        p.error("AWS transport requires --endpoint, --cert, --key and --ca")

    db = init_db(args.db)
    topic = f"race/{args.car_id}/telemetry"
    transport = LocalTransport(args.output) if args.transport == "local" else None
    network_allowed = threading.Event()
    stop = threading.Event()
    sender = None
    if args.transport == "aws":
        network_allowed.set()
        sender = threading.Thread(target=aws_sender,
                                  args=(args, topic, network_allowed, stop), daemon=True)
        sender.start()
    rng = random.Random(42)
    next_seq = db.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM readings").fetchone()[0]
    try:
        for n in range(args.count):
            seq = next_seq + n
            offline = args.offline_at <= n < args.offline_at + args.offline_count
            if args.transport == "aws" and offline:
                network_allowed.clear()
            payload = reading(args.car_id, seq, rng)
            db.execute("INSERT INTO readings(seq, payload) VALUES(?, ?)", (seq, json.dumps(payload)))
            db.commit()  # persist before trying the network
            if args.transport == "aws":
                if not offline:
                    network_allowed.set()
                sent = "async"  # the sender reports uploads independently
            else:
                sent = 0 if offline else drain(db, transport, topic)
            pending = pending_count(db)
            print(f"seq={seq} {'OFFLINE' if offline else 'ONLINE '} sent={sent} queued={pending}")
            time.sleep(args.interval)
        if args.transport == "aws":
            network_allowed.set()
            deadline = time.monotonic() + args.flush_timeout
            while pending_count(db) and time.monotonic() < deadline:
                time.sleep(0.1)
            stop.set()
            sender.join(timeout=0.5)
        else:
            print(f"Final retry: sent={drain(db, transport, topic)}")
        pending = pending_count(db)
        print(f"Complete: {pending} readings remain queued; rerun to retry them.")
    finally:
        stop.set()
        db.close()


if __name__ == "__main__":
    main()
