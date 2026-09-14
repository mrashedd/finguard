import atexit
from datetime import datetime
import json
import os
import time

from confluent_kafka import Producer
from dotenv import load_dotenv

from transaction_loader import json_data



# ==========================================
# 1. Configuration & Initialization         
# ==========================================

# Load environment variables from .env file
load_dotenv()

# Set up Kafka producer configuration options
config = {
    "bootstrap.servers": os.getenv("bootstrap.servers"),
    "client.id": "basic-producer-1",
    "acks": "all",
    "retries": 3,
    "max.in.flight.requests.per.connection": 1,
    "request.timeout.ms": 5000,
    #"log_level": 0,
    'enable.idempotence': 'true'
}

# Create a Kafka Producer instance with the specified settings
producer = Producer(config)



# ==========================================
# 2. Cleanup & Shutdown Handling
# ==========================================

def shutdown():
    """Flushes any unsent messages from the Kafka producer buffer before exiting."""
    print("### Stopping Basic Producer 1 ###")

    remaining = producer.flush(timeout=5)  # Wait up to 5 seconds for messages to be sent

    if remaining == 0:
        with open("transactions_prod_checkpoint.txt", "w") as file:
            file.write(str(row["id"]))

        print("Finished sending messages.")
    else:
        print(f"{remaining} messages were not delivered.")

# Register the shutdown handler to run automatically on script termination
atexit.register(shutdown)




# ==========================================
# 3. Message Processing & Streaming
# ==========================================

topic = "transactions"
previous_timestamp = None

# Load variable back into Python
with open("transactions_prod_checkpoint.txt", "r") as file:
    transaction_checkpoint = int(file.read())
# Iterate over the input dataset and produce messages to Kafka
for row in json_data:
    if row["id"] <= transaction_checkpoint:
        continue  # Skip already processed records

    # Parse transaction date string into a datetime object
    current_timestamp = datetime.strptime(row["date"], "%Y-%m-%d %H:%M:%S")

    # If not the first record, throttle publishing based on time delta
    if previous_timestamp is not None:
        # Sleep for the difference in seconds divided by 60 to simulate real-time data streaming
        time.sleep((current_timestamp - previous_timestamp).total_seconds() / 60)

    # Serialize record to JSON and publish to the target Kafka topic
    producer.produce(topic, value=json.dumps(row).encode("utf-8"))
    producer.poll(0)  # Trigger delivery report callbacks
    
    # Update previous timestamp for the next iteration delay calculation
    previous_timestamp = current_timestamp
    # Save variable to a file
producer.flush()  # Ensure the message is sent before proceeding



