# Kafka Producer — Partitioning by Key

This script demonstrates **key-based partitioning** in Kafka.

Instead of distributing messages automatically (round-robin / sticky partitioning),
Kafka will assign messages to partitions based on the **message key**.

This guarantees:

- Messages with the same key always go to the **same partition**
- Ordering is preserved **per key**

---

## Producer Code

```python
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
```

---

## What This Script Does

### 1. Configure the producer

Two serializers are defined:

- `value_serializer` → converts Python dict → JSON bytes
- `key_serializer` → converts string key → bytes

Kafka requires **keys and values to be bytes** internally.

---

### 2. Send messages with keys

Each message is sent usingUnit called as:

```python
producer.send(topic, key=key, value=value)
```

Providing a key activates **hash-based partitioning**.

Kafka computes:

```text
partition = hash(key) % num_partitions
```

This ensures:

- All `"user1"` messages go to the same partition
- All `"user2"` messages go to the same partition
- Message order is preserved per user

---

### 3. Retrieve metadata

The producer waits for Kafka acknowledgment:

```python
metadata = future.get(timeout=10)
```

This returns:

- partition used
- offset assigned

This is useful for debugging and understanding partition behavior.

---

## Expected Behavior

Example output:

```text
Key=user1 → partition 0
Key=user2 → partition 2
Key=user1 → partition 0
Key=user3 → partition 2
Key=user2 → partition 2
```

Notice:

- The same key always maps to the same partition
- Different keys may map to the same partition
- Some partitions may remain unused depending on the keys

---

## Key Takeaway

Key-based partitioning is used when you need:

- Ordering guarantees per entity (user, order, device, etc.)
- Deterministic partition assignment
- Stateful stream processing

Typical real-world keys:

- user_id
- order_id
- session_id
- device_id
