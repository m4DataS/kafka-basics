from kafka import KafkaConsumer, TopicPartition
import json

# Same group as before
group_id = "my-group"

consumer = KafkaConsumer(
    # 'test-topic',                       # <-- this counts as subscribe() : In Kafka Python, cannot mix subscribe() and assign() for the same consumer
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',       # only used if no committed offsets exist
    group_id=group_id,
    enable_auto_commit=False,           # we will manually control offset with commit()
    value_deserializer=lambda v: json.loads(v.decode('utf-8'))
)

# Assign to all partitions of the topic
partitions = consumer.partitions_for_topic('test-topic')
if partitions is None:
    raise RuntimeError("Topic not found")

topic_partitions = [TopicPartition('test-topic', p) for p in partitions]
consumer.assign(topic_partitions)

# Seek to beginning for **replay**
consumer.seek_to_beginning()

print(f"Replaying all messages for group '{group_id}'...")

for message in consumer:
    print(f"Received: {message.value}")

# Optionally commit offsets after replay
consumer.commit()
