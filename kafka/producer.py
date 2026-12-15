"""Replay review rows from a CSV (label,title,text) to a Kafka topic at a fixed rate.

Run on host:  python kafka/producer.py --csv data/raw/amazon_review_sa_binary_csv/test.csv --rate 200 --limit 5000
Needs:        pip install kafka-python
"""
import argparse
import csv
import json
import time

from kafka import KafkaProducer


def rows(path, limit):
    """Yield up to `limit` dicts with id, label, title, text. A header line (non-numeric label) is skipped.
    `limit` counts reviews sent, so skipped lines do not reduce it; id is the line number in the file."""
    sent = 0
    with open(path, newline="", encoding="utf-8") as f:
        for i, r in enumerate(csv.reader(f)):
            if sent >= limit:
                return
            if len(r) < 3 or (i == 0 and not r[0].strip().isdigit()):
                continue  # short row, or the CSV header (the Kaggle files ship with one)
            sent += 1
            yield {"id": i, "label": r[0], "title": r[1], "text": r[2]}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--csv", default="data/raw/amazon_review_sa_binary_csv/test.csv")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="reviews")
    p.add_argument("--rate", type=float, default=100, help="messages per second")
    p.add_argument("--limit", type=int, default=10000, help="max rows to send")
    a = p.parse_args()

    prod = KafkaProducer(bootstrap_servers=a.bootstrap,
                         value_serializer=lambda v: json.dumps(v).encode("utf-8"))
    start, sent = time.time(), 0
    for msg in rows(a.csv, a.limit):
        prod.send(a.topic, msg)
        sent += 1
        # sleep until this message's slot, keeping the average at --rate
        delay = start + sent / a.rate - time.time()
        if delay > 0:
            time.sleep(delay)
        if sent % 1000 == 0:
            print(f"sent {sent} rows, {sent / (time.time() - start):.1f} rows/s", flush=True)
    prod.flush()
    print(f"done: {sent} rows in {time.time() - start:.1f}s", flush=True)


if __name__ == "__main__":
    main()
