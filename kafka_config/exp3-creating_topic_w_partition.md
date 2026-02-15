# Creating a Kafka Topic with Multiple Partitions in Python

## 1. Python Code `kafka_config/exp3-creating_topic_w_partition1_round_robin.py`

---

## 2. How It Works

1. **`KafkaAdminClient`**  
   - Connects to the Kafka broker cluster  
   - Allows administrative operations like creating topics, altering configs, or deleting topics  

2. **`NewTopic`**  
   - Defines the topic to be created  
   - **`num_partitions=3`** → sets 3 partitions instead of the default 1  
   - **`replication_factor`** → optional; defines how many copies of each partition exist for fault tolerance  

3. **`create_topics([topic])`**  
   - Creates the topic in the Kafka cluster  
   - If the topic already exists, Kafka will raise an exception  

---

## 3. Why Setting Partitions Matters

- **Default partition count is 1** if not specified  
- Increasing partitions allows:
  - **Parallel processing**: multiple consumers can read simultaneously  
  - **Load balancing**: producers sending messages without a key (round-robin) distribute messages across partitions  
  - **Higher throughput**: multiple brokers can handle partitions in parallel  

- Ordering guarantee:
  - Within a partition → messages are ordered  
  - Across partitions → no global ordering, only per-partition ordering  

---

## 4. Practical Example

After running this script:

- `exp3-round-robin` will have **3 partitions**  
- Sending messages **without a key** will trigger **round-robin distribution** across the 3 partitions  
- Consumers reading from the topic can process partitions in parallel, improving throughput

---

## 5. Summary

This Python approach allows you to:

- Programmatically create topics with any number of partitions  
- Avoid the default **1-partition limitation**  
- Prepare topics for experiments with **round-robin message distribution**
