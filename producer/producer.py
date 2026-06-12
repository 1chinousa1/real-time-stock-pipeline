"""
producer.py
---------------------------------------------------------------------
This script is the "data ingestion" stage of our pipeline.

What it does:
    1. Connects to a Kafka broker.
    2. Every few seconds, fetches the latest price for a list of
       stock symbols using the yfinance library.
    3. Packages each price update as a JSON message.
    4. Sends ("produces") that message to a Kafka topic.

Downstream, the consumer (consumer/consumer.py) will read these
messages, process them, and store them in PostgreSQL.

Why Kafka here?
    Kafka acts as a buffer between "fetching data" and "processing
    data". If the consumer is slow or temporarily down, messages
    just wait in the Kafka topic instead of being lost. This is a
    common real-world pattern for decoupling systems.
---------------------------------------------------------------------
"""

import json
import time
from datetime import datetime, timezone

import yfinance as yf
from kafka import KafkaProducer

# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

# The address of the Kafka broker. If you're running Kafka locally
# via Docker (we'll set this up later), this default usually works.
KAFKA_BROKER = "localhost:9092"

# The Kafka "topic" is like a named channel/queue. The producer
# writes to it, and the consumer reads from it.
KAFKA_TOPIC = "stock_prices"

# The list of stock ticker symbols we want to track.
# Feel free to change these to whatever stocks interest you.
SYMBOLS = ["AAPL", "MSFT", "GOOGL", "TSLA", "AMZN"]

# How often (in seconds) we fetch new prices and send them to Kafka.
# Real markets don't update every millisecond for free APIs, so a
# reasonable polling interval (e.g. 10-30 seconds) is fine here.
POLL_INTERVAL_SECONDS = 15


def create_producer() -> KafkaProducer:
    """
    Creates and returns a KafkaProducer instance.

    The `value_serializer` tells the producer how to convert our
    Python dictionaries into bytes before sending them over the
    network. Kafka only deals in raw bytes, so we serialize our
    data to JSON and then encode it as UTF-8 bytes.
    """
    return KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def fetch_price(symbol: str) -> dict | None:
    """
    Fetches the latest available price for a given stock symbol
    using yfinance.

    Returns a dictionary with the symbol, price, and a timestamp,
    or None if the price couldn't be retrieved (e.g. API hiccup).
    """
    try:
        ticker = yf.Ticker(symbol)

        # `fast_info` is a lightweight way to get current price data
        # without downloading full historical data every time.
        price = ticker.fast_info["last_price"]

        return {
            "symbol": symbol,
            "price": round(float(price), 2),
            # We timestamp the data ourselves at fetch-time. Using
            # timezone-aware UTC timestamps avoids ambiguity later.
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as error:
        # In production code you'd log this properly. For our
        # project, printing is fine and keeps things visible
        # during a demo.
        print(f"[producer] Failed to fetch price for {symbol}: {error}")
        return None


def run_producer() -> None:
    """
    Main loop: repeatedly fetch prices for all tracked symbols and
    send each one as a separate Kafka message.
    """
    producer = create_producer()
    print(f"[producer] Connected to Kafka at {KAFKA_BROKER}")
    print(f"[producer] Publishing to topic '{KAFKA_TOPIC}'")
    print(f"[producer] Tracking symbols: {', '.join(SYMBOLS)}")

    try:
        while True:
            for symbol in SYMBOLS:
                data = fetch_price(symbol)

                if data is not None:
                    # Send the message to Kafka. This call is
                    # asynchronous by default - it returns a
                    # "future" immediately.
                    producer.send(KAFKA_TOPIC, value=data)
                    print(f"[producer] Sent: {data}")

            # Make sure all queued messages are actually sent
            # before we sleep, so nothing gets stuck in a buffer.
            producer.flush()

            time.sleep(POLL_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        # Allows us to stop the producer cleanly with Ctrl+C.
        print("\n[producer] Stopping producer...")

    finally:
        producer.close()


if __name__ == "__main__":
    run_producer()
