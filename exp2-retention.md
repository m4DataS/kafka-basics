# Kafka Retention Policy and Its Impact on Replay

## 1. Objective

Understand **how Kafka retention works** and how it affects message replay in consumer groups.

- Show how to **collect retention info** programmatically.  
- Demonstrate how **changing retention** can impact the ability to replay messages.

---

## 2. How Kafka Retention Works

- Kafka stores messages in **topics**, which are divided into **partitions**.  
- Each partition is a **disk-based log**, split into **segments** (files containing multiple messages).  
- **Retention policy** defines **how long Kafka keeps messages** before deleting them, even if consumers haven’t read them.  

### Key Retention Configurations

| Config | Meaning | Example / Default |
| -------- | --------- | ----------------- |
| `retention.ms` | Maximum time a message is kept | 7 days (`604800000 ms`) |
| `retention.bytes` | Max total size of a partition log | `-1` = unlimited |
| `cleanup.policy` | How messages are deleted | `delete` (default) / `compact` |
| `delete.retention.ms` | Delay before deleting eligible segments | 1 day (`86400000 ms`) |
| `segment.bytes` | Max size of a log segment | 1 GB |
| `segment.ms` | Max age of a log segment | 7 days |

---

## 3. Collecting Retention Info Programmatically

Using **Python KafkaAdminClient**, you can retrieve topic configs using `kafka_config/exp2-collect_retention_infos.py`
Output example:

```txt
[
   DescribeConfigsResponse_v2(throttle_time_ms=0,
   "resources="[
      (error_code=0,
      "error_message=""",
      resource_type=2,
      "resource_name=""test-topic",
      "config_entries="[
         "(config_names=""compression.type",
         "config_value=""producer",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""leader.replication.throttled.replicas",
         "config_value=""",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""message.downconversion.enable",
         "config_value=""true",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""min.insync.replicas",
         "config_value=""1",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""segment.jitter.ms",
         "config_value=""0",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""cleanup.policy",
         "config_value=""delete",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""flush.ms",
         "config_value=""9223372036854775807",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""follower.replication.throttled.replicas",
         "config_value=""",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""segment.bytes",
         "config_value=""1073741824",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""retention.ms",
         "config_value=""604800000",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""flush.messages",
         "config_value=""9223372036854775807",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""message.format.version",
         "config_value=""3.0-IV1",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""max.compaction.lag.ms",
         "config_value=""9223372036854775807",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""file.delete.delay.ms",
         "config_value=""60000",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""max.message.bytes",
         "config_value=""1048588",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""min.compaction.lag.ms",
         "config_value=""0",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""message.timestamp.type",
         "config_value=""CreateTime",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""preallocate",
         "config_value=""false",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""min.cleanable.dirty.ratio",
         "config_value=""0.5",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""index.interval.bytes",
         "config_value=""4096",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""unclean.leader.election.enable",
         "config_value=""false",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""retention.bytes",
         "config_value=""-1",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""delete.retention.ms",
         "config_value=""86400000",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""segment.ms",
         "config_value=""604800000",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""message.timestamp.difference.max.ms",
         "config_value=""9223372036854775807",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""segment.index.bytes",
         "config_value=""10485760",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")"
      ]")"
   ]")"
]
```

---

## 4. Altering Retention Info Programmatically

Using **Python KafkaAdminClient**, you can retrieve topic configs using `kafka_config/exp2-alter_retention.py`
Output example:

```text
Retention updated to 1 day successfully
```

```txt
[
   DescribeConfigsResponse_v2(throttle_time_ms=0,
   "resources="[
      (error_code=0,
      "error_message=""",
      resource_type=2,
      "resource_name=""test-topic",
      "config_entries="[
         ...

         "(config_names=""retention.ms",
         "config_value=""86400000",
         "read_only=False",
         config_source=1,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         
         ...

         "(config_names=""retention.bytes",
         "config_value=""-1",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",
         "(config_names=""delete.retention.ms",
         "config_value=""86400000",
         "read_only=False",
         config_source=5,
         "is_sensitive=False",
         "config_synonyms="[
            
         ]")",

         ...

      ]")"
   ]")"
]
```

Retention configs are now updated, to : 86400000 ms = 1 day

---

## 5. How Retention Affects Replay

- Replay depends on messages still existing on disk:

  - If retention.ms = 7 days, you can replay messages sent within the last 7 days.
  - Older messages are deleted, so seek_to_beginning() cannot recover them.
- In your previous experiment with replay_same_group.py:
  - Messages were replayed because they were within the retention period.
- Changing retention.ms to a shorter period (e.g., 1 day) would limit replay to recent messages.

---

## 6. Who manages retention configs?

- Retention policies (retention.ms, retention.bytes, cleanup.policy) are typically set by Kafka administrators or platform engineers.
- Admins decide:
  - How long messages should live
  - Disk space limits per topic
  - Whether topics use delete or compact cleanup
- These settings are global or per-topic, not something developers usually change daily.

A data engineer rarely tweaks retention directly in production. He may check it or request changes if your pipeline requires longer/shorter storage.

---

## 7. What a data engineer focuses on

Day-to-day tasks usually include:

| Area                      | Example Tasks                                                               |
|---------------------------|-----------------------------------------------------------------------------|
| Partitions                | Decide how many partitions a topic needs for throughput/parallelism; read from partitions efficiently|
| Consumers                 | Read messages from topics with KafkaConsumer                                |
| Producers                 | Send messages to topics with KafkaProducer                                  |
| Replay / Offset Management| Decide whether to replay messages, use new consumer groups, or reset offsets|
| Processing Pipelines      | Transform, store, or analyze Kafka messages in real-time (e.g., Spark, Flink, Python scripts) |
| Monitoring                | Check lag, throughput, and whether messages are being consumed properly     |

- Don’t usually manage the underlying storage, disk, or retention — that’s the admin’s responsibility.
- Understanding retention is crucial for designing pipelines that can replay messages safely and avoid missing data.

### How retention affects DE work

- If pipeline needs to reprocess old messages:
  - Must know the retention period
  - Either replay within retention window
  - Or coordinate with the admin if need a longer retention
- For real-time processing, retention is usually not a concern because consume messages immediately.

---

<!-- ## 8. Takeaways

- Kafka retention is time- and size-based, controlled per topic/partition.
- Replay of messages is only possible while messages exist.
- Understanding retention is critical when designing streaming applications, analytics pipelines, or portfolio demos involving message replay.
- Programmatically collecting and modifying retention shows advanced Kafka knowledge for experiments or real-world applications. -->
