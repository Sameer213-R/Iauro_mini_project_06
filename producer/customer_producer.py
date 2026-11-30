
import json
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer


# Project paths
PROJECT_DIR = Path(__file__).resolve().parent.parent
CUSTOMERS_CSV = PROJECT_DIR / "Raw_csv" / "customers.csv"

# Read customer data using Pandas
customers_df = pd.read_csv(
    CUSTOMERS_CSV,
    dtype={
        "customer_id": str
    }
)

print("Customers loaded:", len(customers_df))

# Kafka producer
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

try:
    # Convert DataFrame rows into dictionaries
    customers_records = customers_df.to_dict(orient="records")

    # Send each customer as an event
    for customer in customers_records:
        event = {
            "event_type": "customer",
            "data": customer
        }

        future = producer.send(
            "customer_producer",
            value=event
        )

        # Wait for broker acknowledgement
        metadata = future.get(timeout=10)

        print(
            f"Customer sent: {customer['customer_id']} | "
            f"Partition: {metadata.partition} | "
            f"Offset: {metadata.offset}"
        )

    # Ensure all customer events are delivered
    producer.flush()

    # Send completion event
    producer.send(
        "customers-topic",
        value={
            "event_type": "batch_complete",
            "source": "customers"
        }
    ).get(timeout=10)

    producer.flush()

    print("Customers batch completed successfully!")

finally:
    producer.close()
