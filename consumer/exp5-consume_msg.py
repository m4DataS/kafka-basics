from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "exp5-replication",
    bootstrap_servers="localhost:9092",
    group_id="replication-group",
    auto_offset_reset="earliest",
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

print("Reading messages...\n")
for message in consumer:
    print(f"Partition {message.partition} | Offset {message.offset} | Message: {message.value}")