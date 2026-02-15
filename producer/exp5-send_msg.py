from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

topic = "exp5-replication"

for i in range(5):
    future = producer.send(topic, {"msg": f"replication test {i}"})
    metadata = future.get(timeout=10)
    print(f"Message {i} sent to partition {metadata.partition}, offset {metadata.offset}")

producer.flush()
print("All messages sent!")