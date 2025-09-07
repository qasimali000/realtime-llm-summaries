# producer.py
import json
import time
from confluent_kafka import Producer
from pathlib import Path

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "raw_texts"

conf = {"bootstrap.servers": KAFKA_BOOTSTRAP}
p = Producer(conf)

def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        print(f"Produced to {msg.topic()} partition {msg.partition()} offset {msg.offset()}")

def produce_from_file(path="data/sample_news.jsonl", delay=1.0):
    p.poll(0)
    for line in Path(path).read_text().splitlines():
        record = json.loads(line)
        key = record.get("id", None)
        p.produce(TOPIC, key=str(key), value=json.dumps(record), callback=delivery_report)
        p.poll(0.1)
        time.sleep(delay)
    p.flush()

if __name__ == "__main__":
    produce_from_file()
