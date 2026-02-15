from kafka.admin import KafkaAdminClient, NewTopic

# Connect to Kafka
admin = KafkaAdminClient(
    bootstrap_servers="localhost:9092",
    client_id="admin-client"
)

# Define topics
topics = [
    NewTopic(
        name="exp3-round-robin",
        num_partitions=3,
        # replication_factor=1  # optional
    ),
    NewTopic(
        name="exp3-key",
        num_partitions=3,
        # replication_factor=1  # optional
    )
]

# Create the topics
admin.create_topics(topics)

print("Topics created:")
for t in topics:
    print(f" - {t.name} with {t.num_partitions} partitions")