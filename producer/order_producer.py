
import json
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer


# Project paths
PROJECT_DIR = Path(__file__).resolve().parent.parent
ORDERS_CSV = PROJECT_DIR / "Raw_csv" / "orders.csv"

# Read order data using Pandas
orders_df = pd.read_csv(
    ORDERS_CSV,
    dtype={
        "order_id": str,
        "customer_id": str
    }
)

print("Orders loaded:", len(orders_df))

# Kafka producer
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

try:
    # Convert DataFrame rows into dictionaries
    orders_records = orders_df.to_dict(orient="records")

    # Send each order as an event
    for order in orders_records:
        event = {
            "event_type": "order",
            "data": order
        }

        future = producer.send(
            "order_producer",
            value=event
        )

        # Wait for broker acknowledgement
        metadata = future.get(timeout=10)

        print(
            f"Order sent: {order['order_id']} | "
            f"Partition: {metadata.partition} | "
            f"Offset: {metadata.offset}"
        )

    # Ensure all order events are delivered
    producer.flush()

    # Send completion event
    producer.send(
        "orders-topic",
        value={
            "event_type": "batch_complete",
            "source": "orders"
        }
    ).get(timeout=10)

    producer.flush()

    print("Orders batch completed successfully!")

finally:
    producer.close()
