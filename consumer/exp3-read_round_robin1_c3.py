from kafka import KafkaConsumer
import json

topic = "exp3-round-robin"

# Default consumer subscribing to the topic
consumer = KafkaConsumer(
    topic,
    bootstrap_servers="localhost:9092",
    group_id="group2",      # Kafka will auto-assign partitions within this group
    auto_offset_reset="earliest",  # start from beginning if no committed offset
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

print(f"Subscribed to topic '{topic}' with automatic partition assignment...\n")

for message in consumer:
    print(f"Partition {message.partition} | Offset {message.offset} | Message: {message.value}")