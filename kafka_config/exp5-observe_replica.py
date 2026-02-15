from kafka.admin import KafkaAdminClient, ConfigResource, ConfigResourceType

admin = KafkaAdminClient(
    bootstrap_servers="localhost:9092",
    client_id="replication-observer"
)

# List topics
topics = admin.list_topics()
print("Existing topics:", topics)

# Describe a topic
topic_info = admin.describe_topics(["exp5-replication"])
for info in topic_info:
    print(f"\nTopic: {info['topic']}")
    for p in info['partitions']:
        print(
            f"Partition {p['partition']}: Leader={p['leader']}, "
            f"Replicas={p['replicas']}, ISR={p['isr']}"
        )