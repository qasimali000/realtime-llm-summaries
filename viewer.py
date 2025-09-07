# viewer.py
from confluent_kafka import Consumer
import os, json
from dotenv import load_dotenv
load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP","localhost:9092")
consumer_conf = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "viewer-group",
    "auto.offset.reset": "earliest"
}
c = Consumer(consumer_conf)
c.subscribe(["summaries"])
try:
    print("Viewer started. Waiting for summaries...")
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            continue
        rec = json.loads(msg.value().decode("utf-8"))
        print(f"\nID: {rec['id']}\nTitle: {rec['title']}\nSummary: {rec['summary']}\nKeywords: {rec['keywords']}\n")
except KeyboardInterrupt:
    pass
finally:
    c.close()
