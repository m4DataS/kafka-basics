# Kafka Consumer Replay Experiment — Same Group

## Objective

Demonstrate **replaying messages** for an **existing Kafka consumer group**.  

- Show that messages can be re-read even after the group has already consumed them.  
- Explain how offsets, partitions, and consumer groups work in this context.  

---

## Script Overview: `replay_same_group.py`

The script allows an existing consumer group (`my-group`) to **replay all messages** from a topic (`test-topic`) by manually controlling offsets.  

Key steps:

1. Connect to Kafka with `KafkaConsumer`.
2. Collect all partitions for the topic.
3. Assign the consumer to the partitions manually.
4. Seek to the beginning of each partition.
5. Consume and optionally commit offsets.

---

## Key Concepts and Components

| Component | Comes from | Purpose / Explanation |
| --------- | ---------- | --------------------- |
| `TopicPartition(topic, partition)` | `kafka-python` | Represents a **specific partition** of a topic. Needed for manual assignment. |
| `assign(partitions)` | `KafkaConsumer` method | Manually assigns the consumer to specific partitions, overriding automatic group assignment. |
| `seek_to_beginning()` | `KafkaConsumer` method | Moves offsets to the **earliest message** in the partition(s), enabling replay. |
| `commit()` | `KafkaConsumer` method | Updates the consumer group offsets after replay. Without this, the group may replay the same messages next time. |

---

## Why Manual Assignment is Needed

- Kafka requires **choosing only one way** to consume:
  1. Subscribe by topic name (`subscribe(topics=...)`)
  2. Subscribe by regex pattern
  3. Assign partitions manually (`assign([TopicPartition(...)]`)  

- If you pass `'test-topic'` in the constructor **and** call `assign()`, you get:

```text
IllegalStateError: You must choose only one way to configure your consumer...
```

- Solution: **remove the topic from the constructor** and use manual assignment.

---

## Partition Considerations

- Kafka topics always have at least **1 partition**.  
- Default partitions (if not specified) = 1.  
- Even with a single partition, `assign()` + `seek_to_beginning()` works exactly the same.
- If the topic has multiple partitions:
  - Each partition’s messages are read independently.
  - The script automatically handles all partitions by iterating over `partitions_for_topic()`.

---

## Replay Behavior

- `seek_to_beginning()` resets offsets for the **current consumer session**.
- All messages in all assigned partitions are re-read.  
- `commit()` optionally updates the **group offsets** to reflect the replayed messages.  

### Scenario

- Original consumer group `my-group` consumed messages using `consumer/exp1-consume_msg_grp1.py`.  
- Running `consumer/exp1-s2-reset_offset_msg_grp1.py`:
  - Replays **all messages**, even those already consumed.  
  - Manipulates **Kafka offsets, partitions, and consumer groups**.

---

## Common Questions & Answers

**Q1:** Where do `TopicPartition()`, `assign()`, `seek_to_beginning()`, and `commit()` come from?  
**A1:**  

- `TopicPartition()` → class in `kafka-python`, represents a specific topic partition  
- `assign()` → KafkaConsumer method for manual partition assignment  
- `seek_to_beginning()` → KafkaConsumer method to reset offsets to the earliest message  
- `commit()` → KafkaConsumer method to commit offsets for the group  

---

**Q2:** How does this work if the topic has only 1 partition?  
**A2:**  

- Default partition number = 1 if not specified  
- `partitions_for_topic()` returns `[0]`  
- `assign()` + `seek_to_beginning()` works the same as for multiple partitions  
- Replay still works; only one consumer in the group can consume the messages at a time

---

**Q3:** Can we replay messages multiple times?  
**A3:**  

- Yes. Each time you call `seek_to_beginning()` before consuming, messages are replayed.  
- If you commit offsets after replay, the next session will start from the **last committed offset**, unless you reset it again.  

---
**Q4:** Why do we need `enable_auto_commit=False`?  
**A4:**  

- Prevents Kafka from automatically committing offsets during replay  
- Gives manual control over offsets to ensure **all messages are consumed again**  

---

**Q5:** What’s the difference between `subscribe()` and `assign()`?  
**A5:**  

- `subscribe(topics=...)` → Kafka assigns partitions automatically among consumers in the group  
- `assign([TopicPartition(...)])` → Manual assignment, gives **precise control** over partitions and offsets  
- For replay, manual assignment is necessary to **seek to the beginning** without interference from automatic group assignment  

---

<!-- ## Takeaways

- Shows understanding of **Kafka consumer groups** and **offset tracking**  
- Demonstrates knowledge of **manual partition assignment and replay**  
- Handles **single or multiple partitions dynamically**  
- Explains **why messages can be replayed** safely even for an existing group  
- Addresses common errors (`IllegalStateError`) and solutions -->
