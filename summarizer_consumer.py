import os
import json
from dotenv import load_dotenv
from confluent_kafka import Consumer, Producer, KafkaError
from openai import OpenAI
from typing import Optional


# Load .env
load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")

if not OPENAI_API_KEY:
    raise RuntimeError("Missing OPENAI_API_KEY in environment.")

# Initialize OpenAI client
client = OpenAI(api_key=OPENAI_API_KEY)

# Kafka config
consumer_conf = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": "summarizer-group",
    "auto.offset.reset": "earliest",
}
producer_conf = {"bootstrap.servers": KAFKA_BOOTSTRAP}

consumer = Consumer(consumer_conf)
producer = Producer(producer_conf)

consumer.subscribe(["raw_texts"])


def summarize_text(text: str) -> Optional[str]:
    try:
        response = client.chat.completions.create(
            model="gpt-3.5-turbo",
            messages=[ ... ],
            max_tokens=100,
        )
        return response.choices[0].message.content.strip()
    except Exception as e:
        print("LLM error:", e)
        # fallback mock summary
        return f"[Mock summary] {text[:50]}..."



def main():
    print(f"Listening to raw_texts on {KAFKA_BOOTSTRAP}...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print("Consumer error:", msg.error())
                    continue

            try:
                record = json.loads(msg.value().decode("utf-8"))
                text_id = record.get("id")
                text_content = record.get("content")

                summary = summarize_text(text_content)
                if summary:
                    summary_record = {"id": text_id, "summary": summary}
                    producer.produce(
                        "summaries", json.dumps(summary_record).encode("utf-8")
                    )
                    producer.flush()
                    print(f"Processed id={text_id} → summary produced")
                else:
                    print(f"Failed to summarize id={text_id}")

            except Exception as e:
                print("Error processing message:", e)

    except KeyboardInterrupt:
        print("Shutting down consumer...")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
