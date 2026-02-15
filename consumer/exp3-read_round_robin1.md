# Kafka Consumers — Automatic Partition Assignment

## 1. Experiment Setup

We have **3 consumer scripts** reading from the topic `exp3-round-robin`:

| Consumer | Group ID   |
|----------|------------|
| c1       | group1     |
| c2       | group1     |
| c3       | group2     |

- **c1 and c2** belong to the same consumer group (`group1`).  
  Kafka will **automatically assign partitions** between them for load balancing.  
- **c3** belongs to a different group (`group2`) and will **read all partitions independently**.

---

## 2. Consumer Code Explained

```python
from kafka import KafkaConsumer
import json

topic = "exp3-round-robin"

# Default consumer subscribing to the topic
consumer = KafkaConsumer(
    topic,
    bootstrap_servers="localhost:9092",
    group_id="group2",      # Kafka automatically assigns partitions within this group
    auto_offset_reset="earliest",  # start from beginning if no committed offset
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

print(f"Subscribed to topic '{topic}' with automatic partition assignment...\n")

for message in consumer:
    print(f"Partition {message.partition} | Offset {message.offset} | Message: {message.value}")
```

### Key Points

1. **`group_id`**:
   - Consumers with the same group share partitions.  
   - Consumers in different groups get all partitions independently.  

2. **`auto_offset_reset="earliest"`**:
   - If the consumer has **no committed offset**, it will start reading **from the beginning** of each partition.  

3. **Partition Assignment**:
   - Kafka automatically assigns partitions to consumers in the same group.  
   - For example:
     - With **c1 and c2 in group1** → partitions are split between them.
     - **c3 in group2** → gets all partitions for its group.  

4. **Message Ordering**:
   - Ordering is **guaranteed within a partition**, but not across partitions.  

5. **Consumer Loop**:
   - The `for message in consumer:` loop continuously listens for new messages on assigned partitions.  

---

## 3. Observed Behavior

- **Initial run**:  
  - c1 and c2 share partitions for their group → each sees a subset of messages.  
  - c3 sees **all messages** independently, since it is in a different group.  

- **Subsequent runs of producer**:  
  - Kafka continues **tracking offsets per group**, so each consumer receives messages **starting from the last committed offset**.  
  - Load balancing ensures **parallel consumption** for multiple consumers in the same group.
