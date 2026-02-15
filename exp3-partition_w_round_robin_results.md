# Kafka Consumer Groups & Automatic Partition Assignment — Experiment

## 1. Experiment Setup

We have a topic `exp3-round-robin` with **3 partitions**.  
We launched **3 consumers** with the following configuration:

| Consumer | Group ID   | python file                                |
|----------|------------|--------------------------------------------|
| c1       | group1     | consumer/exp3-read_round_robin1_c1.py      |
| c2       | group1     | consumer/exp3-read_round_robin1_c2.py      |
| c3       | group2     | consumer/exp3-read_round_robin1_c3.py      |

- **Producer script** `producer/exp3-round_robin_send_msg.py` has already sent messages to the topic.  
- Consumers were started in this order: `c2`, `c3`, `c1`.

---

## 2. Initial Consumption (Old Messages)

- **c2** (group1) received **all messages** from all partitions:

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

- **c3** (group2) also received **all messages**, because it belongs to a **different consumer group**.  
- **c1** (group1) received **nothing**, because c2 already read all messages for that group.

> **Observation:** Each consumer group maintains its **own offset tracking**.  
> Messages are consumed **once per group**, not once per consumer.

---

## 3. Sending New Messages (Producer Run 2)

- **c1 and c2** belong to the same group (`group1`)  
- **c3** is alone in `group2`  

After running the producer again:

- **c3** receives **all new messages** from all partitions because only one consumer in its group (`group2`):

```text
Partition 0 | Offset 1 | Message: {'msg': 'hello kafka v2 0'}
Partition 0 | Offset 2 | Message: {'msg': 'hello kafka v2 1'}
Partition 1 | Offset 4 | Message: {'msg': 'hello kafka v2 2'}
Partition 2 | Offset 5 | Message: {'msg': 'hello kafka v2 3'}
Partition 0 | Offset 3 | Message: {'msg': 'hello kafka v2 4'}
Partition 2 | Offset 6 | Message: {'msg': 'hello kafka v2 5'}
Partition 0 | Offset 4 | Message: {'msg': 'hello kafka v2 6'}
Partition 1 | Offset 5 | Message: {'msg': 'hello kafka v2 7'}
Partition 1 | Offset 6 | Message: {'msg': 'hello kafka v2 8'}
Partition 2 | Offset 7 | Message: {'msg': 'hello kafka v2 9'}
```

- **c1 and c2** shared the partitions automatically assigned by Kafka:

**c1 (group1) received:**

```text
Partition 2 | Offset 5 | Message: {'msg': 'hello kafka v2 3'}
Partition 2 | Offset 6 | Message: {'msg': 'hello kafka v2 5'}
Partition 2 | Offset 7 | Message: {'msg': 'hello kafka v2 9'}
```

**c2 (group1) received:**

```text
Partition 0 | Offset 1 | Message: {'msg': 'hello kafka v2 0'}
Partition 0 | Offset 2 | Message: {'msg': 'hello kafka v2 1'}
Partition 1 | Offset 4 | Message: {'msg': 'hello kafka v2 2'}
Partition 0 | Offset 3 | Message: {'msg': 'hello kafka v2 4'}
Partition 0 | Offset 4 | Message: {'msg': 'hello kafka v2 6'}
Partition 1 | Offset 5 | Message: {'msg': 'hello kafka v2 7'}
Partition 1 | Offset 6 | Message: {'msg': 'hello kafka v2 8'}
```

> **Observation:** Kafka automatically **balances partitions among consumers in the same group**.

---

## 4. Deterministic Ordering Across Consumers?

- You can notice that c2 and c3 both initially received messages in the **same order across partitions**.
- This is **not guaranteed by Kafka** — it’s mainly because:
  - There are **few partitions (3)**  
  - Few messages in each partition  
  - Single-threaded producer sent messages sequentially  
- With **more partitions, more consumers, or higher message throughput**, the **order across partitions is not deterministic**.  
- Kafka **guarantees ordering only within each partition**, not across the topic.

---

## 5. Key Takeaways

1. **Consumer groups** track offsets independently — same messages can be read **by different groups**.  
2. **Consumers in the same group** share partitions automatically. Kafka **assigns partitions** for load balancing.  
3. **Ordering is guaranteed per partition**, but **cross-partition order is not guaranteed**.  
4. Manual partition assignment (`assign()`) gives full control but disables automatic rebalancing.  
5. This experiment illustrates the core principles of **parallel consumption and group-based message delivery**.
