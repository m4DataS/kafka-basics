# Reading Kafka Messages by Partition — Round-Robin Example

## 1. Python Code Explanation for `consumer/exp3-read_round_robin.py`

```python
from kafka import KafkaConsumer, TopicPartition
import json

topic = "exp3-round-robin"

# Connect consumer without a group for manual partition control
consumer = KafkaConsumer(
    bootstrap_servers="localhost:9092",
    auto_offset_reset='earliest',  # start from beginning
    enable_auto_commit=False,      # we'll control offsets manually
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

# Assign specific partitions to read
partitions_to_read = [
    TopicPartition(topic, 0),
    TopicPartition(topic, 1),
    TopicPartition(topic, 2)
]
consumer.assign(partitions_to_read)

# Start reading from the beginning of each partition
consumer.seek_to_beginning()

print(f"Reading messages from {len(partitions_to_read)} partitions...\n")

for message in consumer:
    print(f"Partition {message.partition} | Offset {message.offset} | Message: {message.value}")
```

### How the Code Works

1. **Manual Partition Assignment**
   - `TopicPartition(topic, partition)` identifies a specific partition
   - `consumer.assign([ ... ])` attaches the consumer only to those partitions
   - This is **different from subscribing to a topic**, where Kafka automatically assigns partitions

2. **Reading from the Beginning**
   - `seek_to_beginning()` resets the consumer offset for each partition to `0`
   - Ensures all messages are read from the start

3. **Iterating Over Messages**
   - `message.partition` → tells which partition the message came from
   - `message.offset` → shows the message’s position within that partition
   - `message.value` → contains the actual content (JSON-decoded in this case)

---

## 2. Observing Round-Robin Distribution

Example output:

```text
Partition 0 | Offset 0 | Message: {'msg': 'hello kafka 7'}
Partition 1 | Offset 0 | Message: {'msg': 'hello kafka 0'}
Partition 1 | Offset 1 | Message: {'msg': 'hello kafka 1'}
Partition 1 | Offset 2 | Message: {'msg': 'hello kafka 8'}
Partition 1 | Offset 3 | Message: {'msg': 'hello kafka 9'}
Partition 2 | Offset 0 | Message: {'msg': 'hello kafka 2'}
Partition 2 | Offset 1 | Message: {'msg': 'hello kafka 3'}
Partition 2 | Offset 2 | Message: {'msg': 'hello kafka 4'}
Partition 2 | Offset 3 | Message: {'msg': 'hello kafka 5'}
Partition 2 | Offset 4 | Message: {'msg': 'hello kafka 6'}
```

![Run Output](img/exp3-read_round_robin2.png)

- Messages are distributed across partitions by **round-robin**, because no key was provided by the producer  
- Ordering is **only guaranteed within each partition**, not across partitions  
- For example, `hello kafka 0` is in partition 1 and `hello kafka 2` is in partition 2 → cross-partition ordering is not preserved

---

## 3. Key Takeaways

- **Round-robin partitioning** balances the load across partitions, improving throughput  
- **Partition-level ordering** is preserved, but **topic-wide ordering is not guaranteed**  
- Manual assignment and `seek_to_beginning()` allow us to **inspect all partitions independently**  
- This is crucial to understand when designing pipelines that depend on ordering or aggregation
