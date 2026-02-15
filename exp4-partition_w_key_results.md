# Kafka Partitioning by Key — Experiment Notes

## 1. Goal of the Experiment

The goal was to demonstrate **Kafka's message partitioning using a key**:

- Messages with the **same key always go to the same partition**.
- Consumers in the **same group** share partitions automatically.
- Consumers in **different groups** can read the same topic independently.
- Test how partition assignment behaves when a **new consumer joins an existing group**.

---

## 2. Producer Behavior

The producer script (`producer/exp4-send_msg_by_key.py`) sends messages with keys:

```text
Sending messages with keys...

Key=user1 | Message sent to partition 0, offset 0
Key=user2 | Message sent to partition 2, offset 0
Key=user1 | Message sent to partition 0, offset 1
Key=user3 | Message sent to partition 2, offset 1
Key=user2 | Message sent to partition 2, offset 2
```

![Run Output](producer/img/exp4-send_by_key_run1.png)

**Observation:**

- Kafka hashes the key to assign a partition.
- user1 messages → partition 0, user2 and user3 messages → partition 2.
- This guarantees message order per key.

## 3. Consumer Behavior : first run

Three consumers started:

- c1 and c2 in group1
- c3 in group2

All messages from the producer were distributed as:

- c1 (group1):

```text
Partition 0 | Offset 0 | Key=user1 | Message={'msg': 'hello from user1'}
Partition 0 | Offset 1 | Key=user1 | Message={'msg': 'another message from user1'}
Partition 2 | Offset 0 | Key=user2 | Message={'msg': 'hello from user2'}
Partition 2 | Offset 1 | Key=user3 | Message={'msg': 'hello from user3'}
Partition 2 | Offset 2 | Key=user2 | Message={'msg': 'another message from user2'}
```

![Run Output](consumer/img/exp4-read_by_key_c1_run1.png)

- c2 (group1): nothing (all partitions already assigned to c1)
- c3 (group2): receives all messages independently, same as c1.

```text
Partition 0 | Offset 0 | Key=user1 | Message={'msg': 'hello from user1'}
Partition 0 | Offset 1 | Key=user1 | Message={'msg': 'another message from user1'}
Partition 2 | Offset 0 | Key=user2 | Message={'msg': 'hello from user2'}
Partition 2 | Offset 1 | Key=user3 | Message={'msg': 'hello from user3'}
Partition 2 | Offset 2 | Key=user2 | Message={'msg': 'another message from user2'}
```

![Run Output](consumer/img/exp4-read_by_key_c3_run1.png)

## 4. Consumer Behavior : second run

After sending new messages with the same keys:

- Kafka auto-assigns partitions to consumers in a group.
- For group1 with c1 and c2, partitions were distributed:
  - c1 received partition 2 (user2 & user3) :

```text
Partition 2 | Offset 2 | Key=user2 | Message={'msg': 'another message from user2'}
Partition 2 | Offset 3 | Key=user2 | Message={'msg': 'hello from user2 v2'}
Partition 2 | Offset 4 | Key=user3 | Message={'msg': 'hello from user3 v2'}
Partition 2 | Offset 5 | Key=user2 | Message={'msg': 'another message from user2 v2'}
```

![Run Output](consumer/img/exp4-read_by_key_c1_run2.png)

- c2 received partition 0 (user1) :
  
```text
Partition 0 | Offset 2 | Key=user1 | Message={'msg': 'hello from user1 v2'}
Partition 0 | Offset 3 | Key=user1 | Message={'msg': 'another message from user1 v2'}
```

![Run Output](consumer/img/exp4-read_by_key_c2_run2.png)

- c3 (group2) again receives all partitions, because it’s alone in its group.

```text
Partition 0 | Offset 2 | Key=user1 | Message={'msg': 'hello from user1 v2'}
Partition 2 | Offset 3 | Key=user2 | Message={'msg': 'hello from user2 v2'}
Partition 0 | Offset 3 | Key=user1 | Message={'msg': 'another message from user1 v2'}
Partition 2 | Offset 4 | Key=user3 | Message={'msg': 'hello from user3 v2'}
Partition 2 | Offset 5 | Key=user2 | Message={'msg': 'another message from user2 v2'}
```

![Run Output](consumer/img/exp4-read_by_key_c3_run2.png)

**Observation:**

- Kafka decides which partitions each consumer handles; the assignment is automatic.
- Only partitions with active messages and existing consumer groups are balanced.

## 5. Adding a New Consumer (c4) to Group1

- Expectation: Kafka might “auto-scale” partition assignment to use all consumers.
- Actual behavior:
  - c1: still gets partition 2

```text
Partition 2 | Offset 6 | Key=user2 | Message={'msg': 'hello from user2 v3'}
Partition 2 | Offset 7 | Key=user3 | Message={'msg': 'hello from user3 v3'}
Partition 2 | Offset 8 | Key=user2 | Message={'msg': 'another message from user2 v3'}
```

![Run Output](consumer/img/exp4-read_by_key_c1_run3.png)

- c2: lost partition 0, received nothing
- c4: assigned partition 0

```text
Partition 0 | Offset 4 | Key=user1 | Message={'msg': 'hello from user1 v3'}
Partition 0 | Offset 5 | Key=user1 | Message={'msg': 'another message from user1 v3'}
```

![Run Output](consumer/img/exp4-read_by_key_c4_run3.png)

- c3 (group2) unaffected, still gets all partitions

```text
Partition 0 | Offset 4 | Key=user1 | Message={'msg': 'hello from user1 v3'}
Partition 2 | Offset 6 | Key=user2 | Message={'msg': 'hello from user2 v3'}
Partition 0 | Offset 5 | Key=user1 | Message={'msg': 'another message from user1 v3'}
Partition 2 | Offset 7 | Key=user3 | Message={'msg': 'hello from user3 v3'}
Partition 2 | Offset 8 | Key=user2 | Message={'msg': 'another message from user2 v3'}
```

![Run Output](consumer/img/exp4-read_by_key_c3_run3.png)

Takeaway:

- Kafka does reassign partitions when consumers join or leave a group.
- The assignment depends on Kafka’s partition rebalance algorithm.
- If there are more consumers than partitions, some consumers will be idle.

## 6. Key Learnings

1. Key → Partition: All messages with the same key are sent to the same partition → ensures order per key.
2. Consumer Groups: Partitions are distributed among consumers in a group. Only one consumer per partition.
3. Multiple Groups: Each group can independently read all partitions.
4. Rebalance: Adding a new consumer triggers a rebalance, reassigning partitions.
5. Partition vs Consumer Count:
    - More consumers than partitions → some consumers idle
    - More partitions than consumers → consumers get multiple partitions
6. Partitions vs key count:
    - Kafka assigns partitions using:

    ```text
    partition = hash(key) % num_partitions
    ```

    - Where:
        - hash(key) = a deterministic hash of the key string (here : user1, user2, etc.)
        - % num_partitions = modulo operation to map the hash to one of the available partitions (here : 0, 1, 2)

    - How it works for your keys
        - Say you have 3 partitions (0, 1, 2) and 3 keys (user1, user2, user3).
        - Kafka hashes each key to a number (internal hash function, deterministic)
        - Then it calculates hash(key) % 3

        - For example (hypothetical hash values):
            - hash("user1")= 5 --> 5 % 3 = 2 → partition 2
            - hash("user2") = 4 --> 4 % 3 = 1 → partition 1
            - hash("user3") = 8 --> 8 % 3 = 2 → partition 2
        - Result:
            - Partition 0 → unused
            - Partition 1 → used (user2)
            - Partition 2 → used (user1 + user3)
        - So if the hash modulo never produces a given partition number, that partition stays empty.

    - Kafka always uses the same default hash function internally, which is a variant of Murmur2 hash for string keys. This ensures deterministic partitioning: the same key always maps to the same partition, across producers and broker restarts.
    - Can we change the hash function ?
        - Yes, only by implementing a custom Partitioner class and configuring it in the producer.
        - Kafka allows to define a custom partitioner function in the producer.
        - Instead of letting Kafka compute hash(key) % num_partitions, your function can return any partition index (0..N-1).
        - Example in Python:

        ```python
        from kafka import KafkaProducer
        import json

        def custom_partitioner(key_bytes, all_partitions, available_partitions):
            key = key_bytes.decode('utf-8')
            if key.startswith('user1'):
                return 0
            elif key.startswith('user2'):
                return 1
            else:
                return 2

        producer = KafkaProducer(
            bootstrap_servers='localhost:9092',
            key_serializer=lambda k: k.encode('utf-8'),
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            partitioner=custom_partitioner
        )
        ```

        Or

        ```python
        from kafka.partitioner import Partitioner

        class MyPartitioner(Partitioner):
            def __call__(self, key, all_partitions, available_partitions):
                # key is bytes, convert to string
                key_str = key.decode('utf-8') if key else ""
                
                # Custom logic: route based on key content
                if key_str.startswith("user1"):
                    return 0
                elif key_str.startswith("user2"):
                    return 1
                else:
                    # Fallback to default for others
                    return super().__call__(key, all_partitions, available_partitions)
        ```

        Or using round-robin by either leaving key to **None** or customizing it :

        ```python
        def custom_round_robin(key_bytes, all_partitions, available_partitions):
            # simple random example
            import random
            return random.choice(available_partitions)
        ```

### Note

In newer Kafka clients (especially the Java client ≥ 2.4), the default partitioner uses a sticky partitioner strategy when no key is provided: instead of pure round-robin, it temporarily “sticks” to a single partition to batch multiple messages together for better throughput, then switches to another partition — improving performance while still maintaining balanced distribution over time.
