# Kafka Replication — Ensuring High Availability

## 1. What is a Replica?

A **replica** is a copy of a partition stored on a different broker.  
Its main purpose is **fault tolerance** — if the broker holding the leader partition fails, one of the replicas can be promoted to the new leader.

Key points:

- Replicas store the **same messages** as the leader.
- They do **not change how producers or consumers send/receive messages**.
- Consumers always read from the leader, not directly from replicas.

---

## 2. Fields Observed in a Topic

When describing a topic, you will typically see:

| Field                      | Description                                               |
|----------------------------|-----------------------------------------------------------|
| Leader                     | Broker currently handling reads/writes for this partition |
| Replicas                   | All brokers that have a copy of the partition             |
| ISR (In-Sync Replicas)     | Replicas fully caught up with the leader                  |

Example:

```txt
Topic: exp5-replication
Partition 0: Leader=1, Replicas=[1], ISR=[1]
```

- Partition 0 has **2 replicas** (brokers 1 and 2)  
- Broker 1 is the leader  
- Both replicas are in-sync  

---

## 3. What Happens with Consumers & Producers?

- Producers always send messages to the **leader**.  
- Consumers always read from the **leader**.  
- Replicas are **transparent** to both producers and consumers.  
- Only platform engineers (or admin tools) deal with replica assignment, failover, or monitoring.

---

## 4. Example Scenario

- Topic: `exp5-replication`  
- Partitions: 1  
- Replication factor: 1

Observation using admin tools or `KafkaAdminClient` shows:

```txt
Partition 0: Leader=1, Replicas=[1], ISR=[1]
```

![Run Output](kafka_config/img/exp5-observe_replica.png)

- Only one replica exists (same as leader)  
- If you have multiple consumers for this single partition, **all messages are read by partition assignment logic**, replication does not change this.  

> Replication is about **high availability**, not parallelism. It complements partitions rather than replacing them.

---

## 5. Summary

Replication ensures:

- Fault tolerance and data durability
- Seamless leader failover
- Transparent operation for producers and consumers

It does **not**:

- Increase throughput (use partitions for that)
- Change message ordering guarantees
