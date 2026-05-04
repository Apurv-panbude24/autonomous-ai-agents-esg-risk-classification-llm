import random
from kafka import KafkaConsumer
from dotenv import load_dotenv
import os
import json
from pinecone import Pinecone
from openai import OpenAI

load_dotenv()

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC = "esg_raw_data"
INDEX_NAME = "esg-vector-store"

# Kafka consumer
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="latest",
    enable_auto_commit=True,
    group_id="esg-consumer-group",
)

# Pinecone + OpenAI client
pc = Pinecone(api_key=os.getenv("PINECONE_API_KEY"))
index = pc.Index(INDEX_NAME)
client = OpenAI(api_key=os.getenv("OPENAI_API_KEY"))

EMBED_MODEL = "text-embedding-3-small"  

def embed_text(text: str):
    # Fake 10-dimensional embedding for demo purposes
    return [random.random() for _ in range(1536)]

print("✅ consumer_to_pinecone started, waiting for messages...")

for msg in consumer:
    data = msg.value
    msg_type = data.get("type")

    if msg_type == "time_series":
        text = (
            f"Time-series ESG event: ticker {data['ticker']} at {data['timestamp']} "
            f"has price {data['price']:.2f} with ESG proxy score {data['esg_proxy']:.2f}."
        )
        vector_id = f"ts::{data['ticker']}::{data['timestamp']}"

        embedding = embed_text(text)
        index.upsert(
            vectors=[
                {
                    "id": vector_id,
                    "values": embedding,
                    "metadata": {
                        "modality": "time_series",
                        "ticker": data["ticker"],
                        "timestamp": data["timestamp"],
                        "price": data["price"],
                        "esg_proxy": data["esg_proxy"],
                        "description": text,
                    },
                }
            ]
        )
        print(f"✅ stored time-series event: {vector_id}")

    elif msg_type == "news":
        text = (
            f"ESG-related news at {data['timestamp']}: "
            f"headline '{data['headline']}' from {data['source']}."
        )
        vector_id = f"news::{data['timestamp']}::{hash(data['headline'])}"

        embedding = embed_text(text)
        index.upsert(
            vectors=[
                {
                    "id": vector_id,
                    "values": embedding,
                    "metadata": {
                        "modality": "news",
                        "timestamp": data["timestamp"],
                        "headline": data["headline"],
                        "source": data["source"],
                        "description": text,
                    },
                }
            ]
        )
        print(f"✅ stored news item: {vector_id}")

    else:
        print(f"ℹ️ skipping unsupported type: {msg_type}")
