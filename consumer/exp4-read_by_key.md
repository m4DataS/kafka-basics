# Kafka Consumer — Reading Key-Partitioned Messages

This script consumes messages from the topic `exp3-key`, where messages are
partitioned using **keys**.

Multiple consumers are launched:

- `c1`, `c2`, `c4` → group `"group1"`
- `c3` → group `"group2"`

This allows us to observe **consumer-group partition assignment behavior**.

---

## Consumer Code

```python
from kafka import KafkaConsumer
import json

topic = "exp3-key"

consumer = KafkaConsumer(
    topic,
    bootstrap_servers="localhost:9092",
    group_id="group1",
    auto_offset_reset="earliest",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None
)

print(f"Subscribed to topic '{topic}' with key-based messages...\n")

for message in consumer:
    print(f"Partition {message.partition} | Offset {message.offset} | Key={message.key} | Message={message.value}")
```

---

## What This Script Does

### 1. Subscribe to the topic

The consumer subscribes to:

```text
exp3-key
```

Kafka automatically assigns partitions to consumers **within the same group**.

---

### 2. Consumer group behavior

Consumers are organized like this:

```text
group1:
  c1
  c2
  c4

group2:
  c3
```

Kafka guarantees:

- One partition is consumed by **only one consumer per group**
- Different groups read the topic **independently**
- Messages are not duplicated inside a group

---

### 3. Key deserialization

Since the producer sends keys as bytes, the consumer must decode them:

```python
key_deserializer=lambda k: k.decode("utf-8") if k else None
```

Without this, keys would appear as raw bytes.

---

## What Happens During the Experiment

### When only one consumer exists in a group

That consumer receives **all partitions**.

Example:

```text
c1 (group1) → partitions 0 and 2
c3 (group2) → partitions 0 and 2
```

Each group reads messages independently.

---

### When multiple consumers exist in the same group

Kafka performs **partition rebalancing**.

Example:

```text
Partition 0 → c4
Partition 2 → c1
c2 → idle
```

Kafka distributes partitions among available consumers.

Important rule:

> A group cannot use more consumers than partitions.

If there are:

- 3 consumers
- 2 active partitions

Then one consumer will remain idle.

---

## Key Insight

Key-based partitioning controls **where messages go**.
Consumer groups control **who reads them**.

Together, they provide:

- deterministic routing (producer side)
- scalable processing (consumer side)

This is a core Kafka design principle.
