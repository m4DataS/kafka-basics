from kafka import KafkaProducer
import json
import time

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8")  # key must be bytes
)

topic = "exp3-key"

print("Sending messages with keys...\n")

messages = [
    ("user1", {"msg": "hello from user1 v3"}),
    ("user2", {"msg": "hello from user2 v3"}),
    ("user1", {"msg": "another message from user1 v3"}),
    ("user3", {"msg": "hello from user3 v3"}),
    ("user2", {"msg": "another message from user2 v3"})
]

for key, value in messages:
    future = producer.send(topic, key=key, value=value)
    metadata = future.get(timeout=10)
    print(f"Key={key} | Message sent to partition {metadata.partition}, offset {metadata.offset}")
    time.sleep(0.2)

producer.flush()
print("\nDone!")
