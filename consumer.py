
from kafka import KafkaConsumer

# Connect to Kafka and subscribe to topic
consumer = KafkaConsumer(
    "python_producer",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    group_id="my-python-consumer"
)

print("Consumer started...")
print("Waiting for messages...")

# Read messages from Kafka
try:
    for message in consumer:
        received_message = message.value.decode("utf-8")

        print("Message received:", received_message)

except KeyboardInterrupt:
    print("\nConsumer stopped.")

finally:
    consumer.close()
