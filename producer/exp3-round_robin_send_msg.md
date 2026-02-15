# Kafka Producer Demonstrating Round-Robin Partitioning

## 1. Python Code `producer/exp3-round_robin_send_msg.py`

```python
from kafka import KafkaProducer
import json
import time

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

topic = "exp3-round-robin"

print("Sending messages using round-robin partitioning...\n")

for i in range(10):
    future = producer.send(topic, {"msg": f"hello kafka {i}"})
    
    # Wait for Kafka acknowledgement
    metadata = future.get(timeout=10)
    
    print(
        f"Message {i} sent to partition {metadata.partition}, "
        f"offset {metadata.offset}"
    )

    time.sleep(0.3)

producer.flush()
print("\nDone!")
```

---

## 2. How It Works

1. **KafkaProducer setup**  
   - Connects to the Kafka broker (`localhost:9092`)  
   - Uses a **JSON serializer** to encode messages  

2. **Sending messages**  
   - `producer.send(topic, message)` → sends a message asynchronously
        - In Kafka:
            - producer.send() is asynchronous → it does not wait for the broker to confirm the message immediately.
            - Instead, it queues the message in the background and returns immediately.
            - Kafka will handle sending it over the network while your Python code keeps running.
        - Why asynchronous?
            - Performance → you can send hundreds or thousands of messages per second without waiting for each one
            - Non-blocking → your script can continue doing other work while Kafka writes the messages

   - How to wait for confirmation: `future.get(timeout=10)` → waits for the broker to acknowledge and returns **metadata**
   - Metadata includes:
        - `partition` → the partition the message was written to
        - `offset` → the position of the message in the partition

3. **Round-Robin behavior**  
   - Because **no key is provided**, Kafka’s default partitioner distributes messages **evenly across all partitions**  
   - Example for 3 partitions:

     ```text
     Message 0 → partition 0
     Message 1 → partition 1
     Message 2 → partition 2
     Message 3 → partition 0
     ...
     ```

   - This ensures **load balancing** across partitions  

4. **Optional delay**  
   - `time.sleep(0.3)` simulates time between messages  
   - Helps visualize partition cycling in real-time

---

## 3. Output

``` text
Sending messages using round-robin partitioning...

Message 0 sent to partition 1, offset 0
Message 1 sent to partition 1, offset 1
Message 2 sent to partition 2, offset 0
Message 3 sent to partition 2, offset 1
Message 4 sent to partition 2, offset 2
Message 5 sent to partition 2, offset 3
Message 6 sent to partition 2, offset 4
Message 7 sent to partition 0, offset 0
Message 8 sent to partition 1, offset 2
Message 9 sent to partition 1, offset 3
...
Done!
```

![Run Output](img/exp3-round_robin_send_msg_run1.png)

- Each message shows **which partition it landed in** and **its offset**  
- Confirms that **round-robin partitioning** is working

---

## 4. Key Takeaways

- Round-robin only occurs **if no key is provided**  
- Kafka guarantees **ordering within a partition**, not across partitions  
- Multiple partitions allow **parallel consumption and higher throughput**  
- This script helps **visualize message distribution** for educational or portfolio purposes
