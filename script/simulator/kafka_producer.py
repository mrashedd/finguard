import atexit
import json
import os
import time
from datetime import datetime
from pathlib import Path

from confluent_kafka import Producer
from dotenv import load_dotenv

from transaction_loader import json_data


# =================================
# 1. Configuration & Initialization
# =================================

load_dotenv()
project_root = Path(os.getenv('project_root'))
TOPIC = "transactions"
CHECKPOINT_FILE = project_root/"script/simulator/transactions_prod_checkpoint.txt"
FAILED_TRANSACTIONS_FILE = project_root/"script/simulator/failed_transactions.jsonl"

config = {
    "bootstrap.servers": os.getenv("bootstrap.servers"),
    "client.id": "basic-producer-1",
    "acks": "all",
    "retries": 3,
    "message.timeout.ms": 60000,
    "max.in.flight.requests.per.connection": 1,
    "request.timeout.ms": 5000,
    "enable.idempotence": "true",
}

producer = Producer(config)

last_sent_index = None


# ==================================
# 2. Checkpoint, Callback & Shutdown
# ==================================

def load_checkpoint() -> int:
    """Position of the last delivered row. -1 means 'start from the beginning'."""
    try:
        return int(CHECKPOINT_FILE.read_text().strip())
    except(FileNotFoundError, ValueError):
        return -1


def on_delivery(err, msg):
    if err is not None:
        with FAILED_TRANSACTIONS_FILE.open("a", encoding="utf-8") as f:
            f.write(msg.value().decode("utf-8") + "\n")
        print(f"Delivery failed for key={msg.key()}: {err}")


def shutdown():
    """Flush pending messages, then save the checkpoint only if everything was delivered."""
    print("### Stopping Basic Producer 1 ###")

    remaining = producer.flush(timeout=5)

    if remaining > 0:
        print(f"{remaining} messages were not delivered. Checkpoint NOT updated.")
        return

    if last_sent_index is not None:
        CHECKPOINT_FILE.write_text(str(last_sent_index))
        print(f"Finished sending messages. Checkpoint saved at row {last_sent_index}.")


atexit.register(shutdown)


# ==========================================
# 3. Message Processing & Streaming
# ==========================================

checkpoint = load_checkpoint()
previous_timestamp = None
try:
    for index, row in enumerate(json_data):

        if index <= checkpoint:
            continue  # already delivered in a previous run

        current_timestamp = datetime.strptime(row["date"], "%Y-%m-%d %H:%M:%S")
        if previous_timestamp is not None:
            delay = (current_timestamp - previous_timestamp).total_seconds() / 60
            time.sleep(max(0, delay))
            previous_timestamp = max(previous_timestamp, current_timestamp)
        else:
            previous_timestamp = current_timestamp

        producer.produce(
            TOPIC,
            key=str(row["card_id"]),  # same card -> same partition -> ordered
            value=json.dumps(row).encode("utf-8"),
            on_delivery=on_delivery,
        )
        producer.poll(0)  # serve delivery callbacks

        last_sent_index = index  # updated only AFTER produce() succeeds
except KeyboardInterrupt:
    print("Interrupted by user")