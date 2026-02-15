from kafka import KafkaConsumer, TopicPartition
import json

topic = "exp3-round-robin"

# Connect consumer without group (optional: group_id=None for manual control)
consumer = KafkaConsumer(
    bootstrap_servers="localhost:9092",
    auto_offset_reset='earliest',  # start from beginning
    enable_auto_commit=False,      # we'll control offset manually
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

# Assign specific partitions
partitions_to_read = [TopicPartition(topic, 0), TopicPartition(topic, 1), TopicPartition(topic, 2)]
consumer.assign(partitions_to_read)

# Optional: start from the beginning
consumer.seek_to_beginning()

print(f"Reading messages from {len(partitions_to_read)} partitions...\n")

for message in consumer:
    print(f"Partition {message.partition} | Offset {message.offset} | Message: {message.value}")