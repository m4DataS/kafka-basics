from kafka import KafkaProducer
import json
import time

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

topic = "exp3-round-robin"

print("Sending messages using round-robin partitioning...\n")

for i in range(10):
    future = producer.send(topic, {"msg": f"hello kafka v2 {i}"})
    
    # Wait for Kafka acknowledgement
    metadata = future.get(timeout=10)
    
    print(
        f"Message {i} sent to partition {metadata.partition}, "
        f"offset {metadata.offset}"
    )

    time.sleep(0.3)

producer.flush()
print("\nDone!")