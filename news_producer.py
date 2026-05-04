from kafka import KafkaProducer
from datetime import datetime
import json
import time
import requests
from bs4 import BeautifulSoup  # pip install beautifulsoup4

KAFKA_BROKER = "localhost:9092"
TOPIC = "esg_raw_data"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

NEWS_FEED_URLS = [
   
    "https://www.reuters.com/sustainability/",
    "https://www.bloomberg.com/green",
]

def fetch_headlines():
    headlines = []
    for url in NEWS_FEED_URLS:
        try:
            resp = requests.get(url, timeout=5)
            soup = BeautifulSoup(resp.content, "html.parser")
            for tag in (soup.find_all("h2") + soup.find_all("h3"))[:5]:
                text = tag.get_text(strip=True)
                if text:
                    headlines.append({"headline": text, "url": url})
        except Exception as e:
            print(f"⚠️ error fetching {url}: {e}")
    return headlines

def stream_news():
    while True:
        now = datetime.utcnow().isoformat()
        for item in fetch_headlines():
            msg = {
                "type": "news",
                "timestamp": now,
                "headline": item["headline"],
                "source": item["url"],
            }
            producer.send(TOPIC, msg)
            print(f"📰 sent news: {item['headline'][:80]}")
        producer.flush()
        time.sleep(60)  

if __name__ == "__main__":
    stream_news()
