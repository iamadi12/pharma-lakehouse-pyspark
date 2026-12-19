"""Produce synthetic Rx events to Kafka (or to JSON files when Kafka isn't running).

The stream deliberately includes the messy cases a real feed has:
  * duplicates   - the same event resent (same event_id)
  * corrections  - a new event for the same HCP/brand/week with a different count
  * late events  - an older event that arrives after a newer one for the same key
  * bad records  - negative counts and malformed JSON

Usage:
  python -m streaming.producer --kafka localhost:9092 --topic rx_events --events 500
  python -m streaming.producer --to-files data/stream_in --events 500
"""
import argparse
import json
import os
import random
import uuid
from datetime import date, datetime, timedelta, timezone

BRANDS = ["Cardiomax", "Oncoviva"]
ZIPS = ["10001", "10452", "07030", "94105", "94612", "60601", "60614", "02139"]
HCPS = [f"H{i:04d}" for i in range(1, 41)]
WEEKS = [date(2026, 1, 5) + timedelta(weeks=i) for i in range(26)]


def make_events(n: int, seed: int = 7, start: datetime | None = None) -> list:
    """Return n messages (dicts, plus a few raw strings for malformed JSON)."""
    rnd = random.Random(seed)
    clock = start or datetime(2026, 7, 1, tzinfo=timezone.utc)
    out, sent = [], []
    for _ in range(n):
        clock += timedelta(seconds=rnd.randint(1, 30))
        roll = rnd.random()
        if sent and roll < 0.05:                       # duplicate: resend as-is
            out.append(dict(rnd.choice(sent)))
            continue
        if sent and roll < 0.10:                       # correction: same key, new count
            prev = rnd.choice(sent)
            trx = rnd.randint(0, 12)
            ev = {**prev, "event_id": str(uuid.UUID(int=rnd.getrandbits(128))),
                  "trx": trx, "nrx": rnd.randint(0, trx), "event_ts": clock.isoformat()}
        elif sent and roll < 0.13:                     # late: same key, older timestamp
            prev = rnd.choice(sent)
            old = datetime.fromisoformat(prev["event_ts"]) - timedelta(hours=1)
            ev = {**prev, "event_id": str(uuid.UUID(int=rnd.getrandbits(128))),
                  "trx": 99, "nrx": 0, "event_ts": old.isoformat()}
        elif roll < 0.15:                              # bad value
            ev = {"event_id": str(uuid.UUID(int=rnd.getrandbits(128))), "hcp_id": "H0005",
                  "zip": "10001", "brand": "Cardiomax", "week_start": WEEKS[3].isoformat(),
                  "trx": -4, "nrx": 0, "event_ts": clock.isoformat()}
        elif roll < 0.16:                              # malformed JSON
            out.append("{not valid json")
            continue
        else:
            trx = rnd.randint(0, 12)
            ev = {"event_id": str(uuid.UUID(int=rnd.getrandbits(128))),
                  "hcp_id": rnd.choice(HCPS), "zip": rnd.choice(ZIPS),
                  "brand": rnd.choice(BRANDS), "week_start": rnd.choice(WEEKS).isoformat(),
                  "trx": trx, "nrx": rnd.randint(0, trx), "event_ts": clock.isoformat()}
        sent.append(ev)
        out.append(ev)
    return out


def to_line(msg) -> str:
    return msg if isinstance(msg, str) else json.dumps(msg)


def write_files(messages: list, folder: str, per_file: int = 100) -> None:
    os.makedirs(folder, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d%H%M%S%f")
    for i in range(0, len(messages), per_file):
        with open(f"{folder}/rx_events_{stamp}_{i // per_file:04d}.json", "w") as f:
            f.write("\n".join(to_line(m) for m in messages[i:i + per_file]) + "\n")


def send_kafka(messages: list, servers: str, topic: str) -> None:
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers=servers, acks="all")
    for m in messages:
        key = None if isinstance(m, str) else f"{m['hcp_id']}|{m['brand']}".encode()
        producer.send(topic, key=key, value=to_line(m).encode())
    producer.flush()


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--events", type=int, default=500)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--kafka", help="bootstrap servers, e.g. localhost:9092")
    p.add_argument("--topic", default="rx_events")
    p.add_argument("--to-files", help="write JSON-lines files here instead of Kafka")
    a = p.parse_args()
    msgs = make_events(a.events, a.seed)
    if a.to_files:
        write_files(msgs, a.to_files)
        print(f"Wrote {len(msgs)} events to {a.to_files}/")
    else:
        send_kafka(msgs, a.kafka or "localhost:9092", a.topic)
        print(f"Sent {len(msgs)} events to Kafka topic {a.topic}")


if __name__ == "__main__":
    main()
