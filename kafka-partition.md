# Kafka Partitions

## Introduction

Kafka topics are divided into **partitions** to allow the system to scale.  
Partitions enable Kafka to handle large data streams by allowing messages to be **written and consumed in parallel**.

More partitions mean:

- Higher throughput
- Parallel consumption
- Better scalability
- Distribution of data across brokers

A topic with one partition behaves like a single sequential log, while a topic with multiple partitions behaves like **multiple logs processed in parallel**.

---

## Throughput vs Ordering

Kafka guarantees **message ordering only within a partition**, not across partitions.

Example:

```text
partition-0 → msg1, msg4
partition-1 → msg2, msg5
partition-2 → msg3, msg6
```

Kafka cannot guarantee the global ordering between messages stored in different partitions.

This creates a fundamental tradeoff:

| Fewer partitions      | More partitions       |
|-----------------------|-----------------------|
| Strong ordering       | Higher throughput     |
| Sequential processing | Parallel processing   |
| Limited scalability   | High scalability      |

---

## How real systems handle ordering

Because Kafka does not guarantee global ordering, streaming systems typically rely on one of the following strategies.

### Partitioning by key (most common)

Messages with the same key always go to the same partition.

Example:

```python
producer.send("orders", key=b"user-123", value=data)
```

This guarantees ordering per entity (user, device, order, etc.).
Kafka is designed around partition-level ordering, not global ordering.

### Using timestamps in events

Streaming pipelines usually include timestamps in messages:

```json
{
  "event_time": "2026-02-13T10:01:05Z",
  "user_id": 42
}
```

Processing systems can:

- reorder events
- aggregate by time windows
- compute metrics in near real time

This is called event-time processing.
Small buffering windows are normal in streaming systems and do not remove the real-time nature of pipelines.

### Using a single partition (rare)

If strict global ordering is required, a topic can use only one partition.
However, this limits throughput and parallelism and is uncommon in real-world streaming architectures.

## Why Kafka Partitioning? — A Core Concept

### 1. What is Partitioning?

Partitioning in Kafka is a mechanism for **horizontal scaling**.

A topic is divided into multiple partitions so that:

- Data can be written in parallel
- Data can be consumed in parallel
- Load can be distributed across brokers
- Throughput can scale with traffic

Partitioning is **not duplication**.  
It is **distribution (data sharding)**.

---

### 2. Is Partitioning Like Kubernetes Pods?

Conceptually, yes — but only at a high level.

You can think of it like this:

| 1 Unit | Multiple Units |
|--------|----------------|
| 1 partition → limited throughput | 10 partitions → parallel processing |
| 1 pod → limited throughput | 10 pods → scaled workload |

So partitions act like **scaling units**.

However, there is an important difference.

---

### 3. Partitioning ≠ Replication

Partitions are not copies of the same data.

If a topic has 3 partitions:

```text
Partition 0 → part of the data
Partition 1 → another part of the data
Partition 2 → another part of the data
```

Each message belongs to **exactly one partition**.
There is no duplication between partitions.
Kafka decides which partition receives a message based on:

- Round-robin (if no key is provided)
- Hash(key) (if a key is provided)

---

## 4. Where Duplication Actually Happens (Later in exp4.md)
<!-- 
Duplication in Kafka is handled by **replication**, not partitioning.

Example:

- Partition 0 may have 3 replicas.
- One replica is the leader.
- Two replicas are followers.

Replication ensures:

- Fault tolerance
- Data durability
- High availability

So:

Partitioning → Scalability  
Replication → Reliability

These are two separate mechanisms. -->

---

## 5. Why Partitioning Is Necessary

Imagine receiving:

1 million events per second.

If you had:

- 1 partition → 1 sequential log → bottleneck
- 10 partitions → 10 logs written in parallel
- 50 partitions → large-scale distributed throughput

Kafka distributes partitions across brokers, meaning:

- Disk load is distributed
- CPU load is distributed
- Network load is distributed

This allows Kafka to handle very high traffic.

---

## 6. Ordering Tradeoff

Kafka guarantees message ordering **only inside a partition**.

It does NOT guarantee ordering across partitions.

This is a deliberate design choice:

| Fewer Partitions | More Partitions |
|------------------|----------------|
| Strong ordering | Higher throughput |
| Sequential processing | Parallel processing |
| Limited scalability | Scalable architecture |

Kafka prioritizes scalability while preserving ordering where it matters (within a partition).

---

## 7. Mental Model

Think of it like this:

One notebook → one person writes sequentially.  
Ten notebooks → ten people write simultaneously.

Partitioning splits the workload so it can scale.

Kafka is best understood as:

> A distributed commit log optimized for throughput and partitioned ordering.

---

## 8. Final Takeaway

Partitioning exists to:

- Increase throughput
- Enable parallel consumers
- Distribute load across brokers
- Scale horizontally

It is similar to scaling pods or containers conceptually, but technically it represents **data sharding**, not service duplication.

Understanding this distinction is fundamental to designing scalable Kafka pipelines.
