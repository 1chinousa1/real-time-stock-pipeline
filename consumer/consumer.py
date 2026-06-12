"""
consumer.py
---------------------------------------------------------------------
This script is the "processing" stage of our pipeline.

What it does:
    1. Connects to Kafka and subscribes to the 'stock_prices' topic
       (the same topic our producer publishes to).
    2. For each incoming price message:
         - Calculates the percent change vs. the previous price
           we saw for that symbol.
         - Calculates a simple moving average (SMA) over the last
           N prices for that symbol.
    3. Inserts the enriched record into the PostgreSQL
       'stock_prices' table.

Why calculate metrics here (and not in the producer)?
    The producer's job is just to grab raw data as fast/simply as
    possible. Putting calculations in the consumer keeps each part
    of the pipeline focused on one responsibility - a common
    pattern in real data engineering systems.
---------------------------------------------------------------------
"""

import json
from collections import deque, defaultdict

import psycopg2
from kafka import KafkaConsumer

# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC = "stock_prices"

# How many recent prices to use when calculating the moving average.
# E.g. if MOVING_AVERAGE_WINDOW = 5, we average the last 5 prices
# we've seen for that symbol.
MOVING_AVERAGE_WINDOW = 5

# PostgreSQL connection settings. These match the values defined in
# docker-compose.yml. In a real production app, these would come
# from environment variables instead of being hardcoded.
DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "stock_pipeline",
    "user": "stockuser",
    "password": "stockpass",
}


def create_consumer() -> KafkaConsumer:
    """
    Creates and returns a KafkaConsumer subscribed to our topic.

    - value_deserializer: converts the raw bytes Kafka gives us
      back into Python dictionaries (reversing the producer's
      json.dumps + encode step).
    - auto_offset_reset="earliest": if this consumer has never run
      before, start reading from the beginning of the topic instead
      of only new messages. Useful for demos/testing.
    - enable_auto_commit=True: Kafka automatically remembers which
      messages we've already processed, so if we restart the
      consumer, it won't reprocess old messages.
    """
    return KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="stock_pipeline_consumer_group",
    )


def calculate_metrics(symbol: str, price: float, history: dict) -> tuple[float | None, float | None]:
    """
    Given a new price for a symbol, calculates:
        - percent_change: % difference from the previous price
        - moving_average: average of the last MOVING_AVERAGE_WINDOW
          prices (including this new one)

    `history` is a dictionary mapping symbol -> deque of recent
    prices. A deque with maxlen automatically drops the oldest
    item once it's full, which is exactly what we want for a
    rolling window.

    Returns (percent_change, moving_average). Either value may be
    None if we don't have enough history yet (e.g. the very first
    price we've seen for a symbol).
    """
    prices = history[symbol]

    # Calculate percent change vs. the previous price, if we have one.
    percent_change = None
    if len(prices) > 0:
        previous_price = prices[-1]
        if previous_price != 0:
            percent_change = ((price - previous_price) / previous_price) * 100
            percent_change = round(percent_change, 3)

    # Add the new price to this symbol's history.
    prices.append(price)

    # Calculate the moving average over whatever history we have
    # so far (up to MOVING_AVERAGE_WINDOW prices).
    moving_average = round(sum(prices) / len(prices), 2)

    return percent_change, moving_average


def insert_record(cursor, record: dict) -> None:
    """
    Inserts one processed stock record into the stock_prices table.

    Using a parameterized query (the %s placeholders) instead of
    string formatting protects against SQL injection and is the
    correct way to pass values to psycopg2.
    """
    cursor.execute(
        """
        INSERT INTO stock_prices (symbol, price, percent_change, moving_average)
        VALUES (%s, %s, %s, %s)
        """,
        (
            record["symbol"],
            record["price"],
            record["percent_change"],
            record["moving_average"],
        ),
    )


def run_consumer() -> None:
    """
    Main loop: continuously read messages from Kafka, process them,
    and store the results in PostgreSQL.
    """
    consumer = create_consumer()
    print(f"[consumer] Connected to Kafka at {KAFKA_BROKER}")
    print(f"[consumer] Listening on topic '{KAFKA_TOPIC}'")

    # Connect to PostgreSQL once and reuse the connection.
    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = True  # Commit each insert immediately.
    cursor = conn.cursor()
    print("[consumer] Connected to PostgreSQL")

    # Keeps track of recent prices per symbol for the moving average.
    # defaultdict + deque(maxlen=N) gives us an automatically-sized
    # rolling window per symbol with no extra bookkeeping.
    price_history = defaultdict(lambda: deque(maxlen=MOVING_AVERAGE_WINDOW))

    try:
        # `for message in consumer` blocks here, waiting for new
        # messages. Each `message.value` is already a Python dict
        # thanks to our value_deserializer.
        for message in consumer:
            data = message.value
            symbol = data["symbol"]
            price = data["price"]

            percent_change, moving_average = calculate_metrics(
                symbol, price, price_history
            )

            record = {
                "symbol": symbol,
                "price": price,
                "percent_change": percent_change,
                "moving_average": moving_average,
            }

            insert_record(cursor, record)
            print(f"[consumer] Stored: {record}")

    except KeyboardInterrupt:
        print("\n[consumer] Stopping consumer...")

    finally:
        cursor.close()
        conn.close()
        consumer.close()


if __name__ == "__main__":
    run_consumer()
