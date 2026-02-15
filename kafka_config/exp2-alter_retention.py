from kafka.admin import ConfigResource, ConfigResourceType, KafkaAdminClient

admin = KafkaAdminClient(
    bootstrap_servers="localhost:9092",
)

# Create a ConfigResource with the config dict
topic_resource = ConfigResource(
    ConfigResourceType.TOPIC,
    "test-topic",
    configs={
        "retention.ms": "86400000"  # 1 day
    }
)

# Apply the config change
admin.alter_configs([topic_resource])

print("Retention updated to 1 day successfully")