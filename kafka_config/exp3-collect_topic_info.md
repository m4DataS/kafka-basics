# Inspecting Kafka Topics and Partitions

## 1. Python Code to Retrieve Topic Information

The code in `kafka_config/exp3-collect_topic_info.py` uses Kafka's **Admin API** to list all topics and collect partition/replication details:

### How it works

1. `KafkaAdminClient` → connects to the Kafka cluster  
2. `list_topics()` → returns all topic names available  
3. `describe_topics([topic_name])` → gives detailed metadata about each topic:  
   - Number of partitions  
   - Leader broker for each partition  
   - Replicas and in-sync replicas (ISR)  
4. Loop through partitions to see exactly **where data is stored and how it’s replicated**

---

## 2. Understanding the Results

Example output:

``` text
Topic: test-topic
Partitions: 1
  Partition 0: Leader=1, Replicas=[1], ISR=[1]

Topic: exp3-round-robin
Partitions: 3
  Partition 0: Leader=1, Replicas=[1], ISR=[1]
  Partition 1: Leader=1, Replicas=[1], ISR=[1]
  Partition 2: Leader=1, Replicas=[1], ISR=[1]

Topic: __consumer_offsets
Partitions: 50
  Partition 0: Leader=1, Replicas=[1], ISR=[1]
  ...
```

### 2.1 Partitions (Experiment 3)

- **`exp3-round-robin` → 3 partitions**  
  Messages will be distributed across 3 partitions when no key is provided, demonstrating **round-robin partitioning**.  

- **Partitions** are the units of parallelism in Kafka:
  - More partitions → higher throughput and parallel consumption  
  - Ordering is guaranteed **within a partition only**, not across partitions

---

### 2.2 Experiment 2 additional info

#### `test-topic` Previous used topic

- **`test-topic` → 1 partition**  
  All messages sent to this topic will go to **partition 0**, so round-robin cannot be observed.  

#### `__consumer_offsets` Topic

- **Special internal topic**, automatically created by Kafka  
- Stores **offsets of all consumer groups**  
- Tracks **where each consumer group has read in each partition**  
- Allows consumers to **resume from the last committed offset**, or for `exp1-s2` to **replay messages** using the same group or a new group  (by resetting the offset to 0)

In previous experiments:

- When consumed messages with `group_id='my-group'`:
  - Kafka updated `__consumer_offsets` with the last read offsets
- Using `seek(0)` or a new consumer group allowed replay of messages because Kafka looks at `__consumer_offsets` to decide where to start

---

## 3. Key Takeaways

| Concept              | Explanation                                   | Relation to Experiment |
|----------------------|-----------------------------------------------|------------------------|
| Partitions           | Logical data slices of a topic                | Demonstrates round-robin distribution and parallel consumption |
| Replicas & ISR       | Copies of partitions for fault tolerance      | Ensures reliability, not directly seen in round-robin |
| `__consumer_offsets` | Internal topic storing consumer group offsets | Explains why the same group cannot re-read messages unless offset is reset |
| Round-Robin Behavior | Messages without a key cycle across partitions| Observed in `exp3-round-robin` with multiple partitions |

---

This demonstrates **how to inspect topic metadata** and **understand the relationship between partitions, consumers, and offsets**, linking the current partition experiment to your previous replay experiment.
