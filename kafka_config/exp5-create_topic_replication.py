from kafka.admin import KafkaAdminClient, NewTopic

admin = KafkaAdminClient(
    bootstrap_servers="localhost:9092",
    client_id="replication-test"
)

topic = NewTopic(
    name="exp5-replication",
    num_partitions=1,
    replication_factor=1  # just 1 replica for this test
)

try:
    admin.create_topics([topic])
    print("Topic created: exp5-replication with 1 partition, 1 replica")
except Exception as e:
    print("Topic creation failed:", e)
