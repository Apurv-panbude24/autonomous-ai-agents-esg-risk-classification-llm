from kafka import KafkaProducer
import yfinance as yf
from datetime import datetime
import json
import time

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

topic = "esg_raw_data"

def send_stock_ticks():
    tickers = ["AAPL", "TSLA"]
    while True:
        for ticker in tickers:
            stock = yf.Ticker(ticker)
            data = stock.history(period="1d")
            price = float(data["Close"].iloc[-1]) if not data.empty else 0.0

            msg = {
                "type": "time_series",
                "ticker": ticker,
                "timestamp": datetime.now().isoformat(),
                "price": price,
                "esg_proxy": 0.75,
            }

            producer.send(topic, msg)
            print(f"📈 sent {ticker}: {price}")
        producer.flush()
        time.sleep(10)

if __name__ == "__main__":
    send_stock_ticks()
