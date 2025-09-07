# Realtime LLM Summaries

A real-time machine learning pipeline that ingests text, processes it with an LLM (OpenAI GPT), and produces concise summaries — powered by **Kafka (Redpanda)**, **Python**, and **OpenAI**.

---

## 🚀 Features
- **Producer**: Streams raw text into Kafka (`raw_texts` topic).
- **Consumer**: Listens for new messages, calls an LLM to summarize, and publishes results to Kafka (`summaries` topic).
- **Streaming pipeline**: Fully event-driven, built with [confluent-kafka-python](https://github.com/confluentinc/confluent-kafka-python).
- **OpenAI integration**: Summarization via `gpt-3.5-turbo` (or `gpt-4o-mini`).
- **Dockerized broker**: Redpanda for Kafka-compatible messaging.

---

## 📂 Project Structure
```
realtime-llm-summaries/
├── producer.py             # Produces raw text into Kafka
├── summarizer_consumer.py  # Consumes raw text, calls LLM, produces summaries
├── docker-compose.yml      # Spins up Redpanda broker
├── .env.example            # Example environment variables
└── README.md               # Project documentation
```

---

## 🛠️ Setup

### 1. Clone repo
```bash
git clone https://github.com/qasimali000/realtime-llm-summaries.git
cd realtime-llm-summaries
```

### 2. Create virtual environment
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 3. Configure environment
Copy `.env.example` → `.env` and update values:

```ini
# .env
KAFKA_BOOTSTRAP=localhost:9092
OPENAI_API_KEY=your_api_key_here
```

### 4. Start Kafka (Redpanda)
```bash
docker compose up -d
```

This runs a Kafka-compatible broker at `localhost:9092`.

---

## ▶️ Running the Pipeline

### Start producer
In one terminal:
```bash
python producer.py
```

### Start consumer
In another terminal:
```bash
python summarizer_consumer.py
```

Producer pushes text → Consumer summarizes → Summary written back to Kafka (`summaries` topic).

---

## ✅ Example Output

Producer terminal:
```
Produced to raw_texts partition 0 offset 0
Produced to raw_texts partition 0 offset 1
```

Consumer terminal:
```
Listening to raw_texts on localhost:9092...
Processed id=1 → summary produced
Processed id=2 → summary produced
```

---

## 🧪 Testing Without Quota
If you run out of OpenAI credits, the consumer can be configured with a **mock fallback** that returns a placeholder summary while preserving Kafka flow.

---

## 📖 Medium Article
A full write-up of this project is available on [Medium](https://medium.com/@capali) (coming soon).

---

## 🛠️ Tech Stack
- [Python 3.9+](https://www.python.org/)
- [confluent-kafka-python](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/index.html)
- [OpenAI Python SDK](https://pypi.org/project/openai/)
- [Redpanda](https://redpanda.com/) (Kafka-compatible broker)
- [Docker Compose](https://docs.docker.com/compose/)

---

## 📌 Next Steps
- Add **FastAPI** layer for REST endpoints
- Stream summaries into a database (Postgres / MongoDB)
- Build a simple frontend dashboard

---

## 🤝 Contributing
Pull requests welcome! For major changes, please open an issue first to discuss what you’d like to change.

---

## 📄 License
MIT License
