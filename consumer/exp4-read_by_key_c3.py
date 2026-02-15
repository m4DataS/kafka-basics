from kafka import KafkaConsumer
import json

topic = "exp3-key"

consumer = KafkaConsumer(
    topic,
    bootstrap_servers="localhost:9092",
    group_id="group2",
    auto_offset_reset="earliest",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None
)

print(f"Subscribed to topic '{topic}' with key-based messages...\n")

for message in consumer:
    print(f"Partition {message.partition} | Offset {message.offset} | Key={message.key} | Message={message.value}")