
import json
from pathlib import Path

import pandas as pd
from kafka import KafkaConsumer


# Project paths
PROJECT_DIR = Path(__file__).resolve().parent.parent
OUTPUT_DIR = PROJECT_DIR / "Sink_data"
OUTPUT_CSV = OUTPUT_DIR / "combined_orders.csv"
DATA_TOPICS = ("order_producer", "customer_producer")
COMPLETION_TOPICS = ("orders-topic", "customers-topic")

# Create output folder if it does not exist
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Store received records
orders_data = []
customers_data = []

# Track producer completion
completed_batches = set()
data_end_offsets = None

# Kafka consumer
consumer = KafkaConsumer(
    *DATA_TOPICS,
    *COMPLETION_TOPICS,
    bootstrap_servers="localhost:9092",
    group_id="csv-join-consumer-v1",
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

print("Consumer started...")
print("Waiting for order and customer events...")

try:
    for message in consumer:
        event = message.value
        event_type = event.get("event_type")

        # Process order event
        if event_type == "order":
            order = event["data"]
            orders_data.append(order)

            print("Order received:", order["order_id"])

        # Process customer event
        elif event_type == "customer":
            customer = event["data"]
            customers_data.append(customer)

            print("Customer received:", customer["customer_id"])

        # Process producer completion event
        elif event_type == "batch_complete":
            source = event.get("source")
            completed_batches.add(source)

            print(f"{source} producer finished.")

        # Wait until both producers finish
        if completed_batches == {"orders", "customers"}:
            if data_end_offsets is None:
                data_partitions = [
                    partition
                    for partition in consumer.assignment()
                    if partition.topic in DATA_TOPICS
                ]
                data_end_offsets = consumer.end_offsets(data_partitions)

            data_is_consumed = all(
                consumer.position(partition) >= end_offset
                for partition, end_offset in data_end_offsets.items()
            )
            if not data_is_consumed:
                continue

            print("\nBoth batches received.")
            print("Processing data with Pandas...")

            # Convert records to DataFrames
            orders_df = pd.DataFrame(orders_data)
            customers_df = pd.DataFrame(customers_data)

            # Remove duplicate order records
            orders_df = orders_df.drop_duplicates(
                subset=["order_id"],
                keep="last"
            )

            # Remove duplicate customer records
            customers_df = customers_df.drop_duplicates(
                subset=["customer_id"],
                keep="last"
            )

            # Join orders with customer information
            combined_df = pd.merge(
                orders_df,
                customers_df,
                on="customer_id",
                how="left",
                validate="many_to_one",
                indicator=True
            )

            # Check for orders without matching customers
            unmatched_orders = combined_df[
                combined_df["_merge"] == "left_only"
            ]

            if not unmatched_orders.empty:
                print(
                    "Warning: Orders without matching customers:",
                    len(unmatched_orders)
                )

            # Remove merge indicator from final output
            combined_df = combined_df.drop(columns=["_merge"])

            # Save combined data using Pandas
            combined_df.to_csv(
                OUTPUT_CSV,
                index=False
            )

            print("\nData processing completed!")
            print("Total orders:", len(orders_df))
            print("Total customers:", len(customers_df))
            print("Combined records:", len(combined_df))
            print("Output file:", OUTPUT_CSV)

            print("\nPreview of combined data:")
            print(combined_df.head())

            # Commit Kafka offsets after writing output
            consumer.commit()

            print("\nKafka offsets committed.")
            print("Pipeline completed successfully!")

            break

except KeyboardInterrupt:
    print("\nConsumer stopped manually.")

finally:
    consumer.close()
    print("Consumer closed.")
