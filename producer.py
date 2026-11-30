
from kafka import KafkaProducer

# Connect to Kafka broker
producer = KafkaProducer(
    bootstrap_servers="localhost:9092"
)

# Message to send
message = "Hello Kafka! This is my first kafka."

# Send message to Kafka topic
producer.send(
    "python_producer",
    value=message.encode("utf-8")
)

# Ensure message is delivered
producer.flush()

print("Message sent successfully!")

# Close producer
producer.close()
