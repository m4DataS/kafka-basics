from kafka.admin import KafkaAdminClient, ConfigResource, ConfigResourceType

admin = KafkaAdminClient(
    bootstrap_servers="localhost:9092",
)

# Define the topic
topic_resource = ConfigResource(
    ConfigResourceType.TOPIC,
    "test-topic"
)

# Describe configs
configs = admin.describe_configs([topic_resource])
print(configs)
