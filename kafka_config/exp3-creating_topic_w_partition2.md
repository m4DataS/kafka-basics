# Creating Multiple Kafka Topics in Python

## 1. Purpose of the Script

This Python script uses **KafkaAdminClient** to create two topics:

- `exp3-round-robin` → for round-robin message distribution  
- `exp3-key` → for key-based partitioning  

Both topics are created with **3 partitions**. This allows experiments showing **round-robin vs key-based partitioning**.

---

## 2. Key Features

- Connects to Kafka with `KafkaAdminClient`  
- Defines multiple topics using `NewTopic`  
- Calls `admin.create_topics(topics)` to create them in the cluster  
- Prints confirmation including the topic name and number of partitions  

---

## 3. Behavior When a Topic Already Exists

- If a topic already exists (e.g., `exp3-round-robin`), Kafka will **not recreate it**  
- Instead, Python raises a **`TopicAlreadyExistsError`**:

```text
kafka.errors.TopicAlreadyExistsError: [Error 36] Topic 'exp3-round-robin' already exists.
```

- This ensures you don’t accidentally overwrite existing topics  
- You can catch this error in Python if needed, by addind the following lines to `kafka_config/exp3-creating_topic_w_partition3_both_topics.py` or `kafka_config/exp3-creating_topic_w_partition2_by_key.py`:

```python
from kafka.errors import TopicAlreadyExistsError

try:
    admin.create_topics(topics)
except TopicAlreadyExistsError as e:
    print("One or more topics already exist:", e)
```

---

## 4. Summary

- This script **safely creates new topics** for experiments  
- Existing topics are **not overwritten**, preventing data loss  
- After running this, you have:
  - `exp3-round-robin` → round-robin partitioning experiment  
  - `exp3-key` → key-based partitioning experiment
