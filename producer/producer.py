"""
Step 3 - Kafka producer.

Reads fraudTest.csv and sends each transaction to Kafka as a JSON message,
in time order, at a controlled speed. This turns a static CSV file into a
"live" stream of card payments, as if they were happening right now.
"""

import json
import os
import time
from datetime import datetime, timezone

import pandas as pd
from confluent_kafka import Producer

# ---- Settings (can be changed in docker-compose.yml without editing code) ----
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")      # where Kafka is
TOPIC = os.getenv("TOPIC", "transactions.raw")              # where we write
DATA_FILE = os.getenv("DATA_FILE", "/data/raw/fraudTest.csv")
RATE = int(os.getenv("RATE", "200"))                        # messages per second
LIMIT = int(os.getenv("LIMIT", "0"))                        # 0 = send every row


def wait_for_kafka(producer: Producer) -> None:
    """Kafka can take a few seconds to start: retry until it answers."""
    for attempt in range(30):
        try:
            producer.list_topics(timeout=5)
            print("Connected to Kafka", flush=True)
            return
        except Exception:
            print(f"Waiting for Kafka... ({attempt + 1}/30)", flush=True)
            time.sleep(2)
    raise SystemExit("Kafka is not reachable, stopping.")


errors = 0


def on_delivery(err, msg):
    """Kafka calls this for every message: we only count failures."""
    global errors
    if err is not None:
        errors += 1


def main() -> None:
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "linger.ms": 20,            # group messages into small batches (faster)
        "acks": "all",              # wait until Kafka has safely stored them
    })
    wait_for_kafka(producer)

    # 1. Load the CSV. Card numbers and zip codes are kept as text (they are IDs, not numbers).
    df = pd.read_csv(DATA_FILE, dtype={"cc_num": str, "zip": str})
    df = df.drop(columns=[c for c in df.columns if c.startswith("Unnamed")])  # useless index column

    # 2. Replay in the order the payments really happened.
    df = df.sort_values("unix_time").reset_index(drop=True)
    if LIMIT > 0:
        df = df.head(LIMIT)
    total = len(df)
    print(f"Loaded {total} transactions, sending to '{TOPIC}' at {RATE} msg/s", flush=True)

    start = time.time()
    for i, row in enumerate(df.to_dict(orient="records"), start=1):
        # 3. event_time = the moment we replay it, so Spark sees a "live" stream.
        #    The original date stays in trans_date_trans_time.
        row["event_time"] = datetime.now(timezone.utc).isoformat()

        # 4. Send it. key = card number -> all payments of one card go to the
        #    same partition, so they stay in order.
        producer.produce(
            TOPIC,
            key=row["cc_num"],
            value=json.dumps(row, default=str),
            on_delivery=on_delivery,
        )
        producer.poll(0)  # let Kafka report deliveries

        # 5. Speed control: after each block of RATE messages, wait for the rest of the second.
        if i % RATE == 0:
            elapsed = time.time() - start
            expected = i / RATE
            if expected > elapsed:
                time.sleep(expected - elapsed)

        if i % 10_000 == 0:
            print(f"Sent {i}/{total} (errors: {errors})", flush=True)

    producer.flush()  # make sure everything left in the buffer is sent
    print(f"Done: sent {total} messages in {time.time() - start:.0f}s (errors: {errors})", flush=True)


if __name__ == "__main__":
    main()
