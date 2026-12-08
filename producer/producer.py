"""Reads MOCK_DATA*.csv files and sends every row as a JSON message to Kafka."""
import csv
import glob
import json
import os
import re
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.environ.get("KAFKA_TOPIC", "pet_sales")
DATA_DIR = os.environ.get("DATA_DIR", "/data")
DELAY = float(os.environ.get("SEND_DELAY_SEC", "0"))


def file_sort_key(path):
    # "MOCK_DATA.csv" -> 0, "MOCK_DATA (3).csv" -> 3
    m = re.search(r"\((\d+)\)", os.path.basename(path))
    return int(m.group(1)) if m else 0


def ensure_topic():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    for fut in admin.create_topics([NewTopic(TOPIC, num_partitions=1, replication_factor=1)]).values():
        try:
            fut.result()
        except Exception as e:  # topic already exists is fine
            print(f"create_topics: {e}")


def main():
    ensure_topic()
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    files = sorted(glob.glob(os.path.join(DATA_DIR, "*.csv")), key=file_sort_key)
    total = 0
    for path in files:
        name = os.path.basename(path)
        with open(path, encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                # "id" repeats in every file, so add the file name to build a unique fact key
                row["source_file"] = name
                producer.produce(TOPIC, value=json.dumps(row, ensure_ascii=False).encode("utf-8"))
                producer.poll(0)
                total += 1
                if DELAY:
                    time.sleep(DELAY)
        print(f"sent {name}, total={total}")
    producer.flush()
    print(f"done: {total} messages -> {TOPIC}")


if __name__ == "__main__":
    main()
