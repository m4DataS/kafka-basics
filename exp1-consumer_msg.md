# Kafka Consumer Group Experiment 1

**Objective:**  
Demonstrate Kafka consumer group behavior: messages are delivered **once per group**, and multiple consumers in the **same group** will **divide partitions**.

---

## Experiment Setup

1. **Producer:** sends a message to topic `test-topic`.
   - Script: `producer/exp1-send_msg.py`

2. **Consumers:** two scripts in the **same consumer group** `my-group`.
   - `consumer/exp1-consume_msg_grp1.py`
   - `consumer/exp1-consume_msg_grp1_copy.py`

---

## Observations

1. **Sequential run**
   - Run `exp1-consume_msg_grp1.py` first → it receives the message.
   - Run `consumer/exp1-consume_msg_grp1_copy.py` afterwards → it does **not see the message**, even with `auto_offset_reset='earliest'`.
   - **Reason:** offsets are committed for the group; Kafka delivers messages **once per group**.

2. **Simultaneous run**
   - Start both consumers at the same time.
   - Only **one consumer** receives the message.
   - **Reason:** Kafka partitions are assigned to consumers in the group; each message is sent **to only one consumer per partition**.

---

## Takeaways

- Kafka consumer groups **guarantee at-most-once delivery per group**, not per consumer.
- To allow **replaying all messages** for testing or analytics:
  - Use **a new group**.
  - Or **reset offsets** for the existing group.

> Next experiment: create scripts showing **replay with a new group** and **reset offsets for an existing group**.

### Experiment 1 Replay: Same Group

**Objective:** Replay all messages for an **existing group**.

- Script: `consumer/replay_same_group.py`
- Uses **seek_to_beginning** to reset offsets for the current consumer session.
- All messages in `test-topic` are read **again**, even though the group had already consumed them.

**Key takeaway:**  

- Kafka allows **replaying messages** without creating a new group.
- The same group can read messages from the start by **resetting offsets**.
