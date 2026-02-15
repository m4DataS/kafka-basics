# Kafka Ingestion Experiments — Portfolio & Learning

Kafka Ingestion Demo: This repository contains a series of Kafka experiments designed to **demonstrate key data engineering concepts** in real-time data ingestion, partitioning, message replay, and replication.  
It can serve as both a **learning resource** and a **portfolio showcase** for clients or recruiters.
Explores core Kafka concepts for data engineering—producing/consuming messages, retention, partitions (with/without keys), and replication—using Python and Docker. 
It is a small hands-on portfolio to showcase Kafka fundamentals and real-time data handling.
---

## 🎯 Project Goal

The goal is to **understand and showcase Kafka ingestion concepts** through hands-on experiments:

1. **Producing and consuming messages** — sending and reading data from Kafka topics.  
2. **Retention policies** — understand how long messages are stored and how it affects replay.  
3. **Partitions** — distribute data across partitions to allow parallel processing and increase throughput.  
4. **Keys** — ensure ordering by key and control partition assignment.  
5. **Replication** — increase fault tolerance and availability by replicating partitions across brokers.

These experiments show that you understand **both the data engineering side (ingestion, replay, partitioning)** and **platform engineering side (replication, multi-broker setup)**.

---

## ⚙️ How to Replicate the Experiments

### 1. Setup Kafka with Docker

Create a `docker-compose.yml`. You can use the one in this repo `kafka_config/docker-compose.yml` or create your own with similar services:

```yaml
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: zookeeper
    ports:
      - "2181:2181"
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    depends_on:
      - zookeeper
```

Then run the containers:

```bash
docker-compose up -d
```

Kafka will be available on localhost:9092 and Zookeeper on localhost:2181.

### 2. Setup Python Environment

Create a virtual environment and install the required dependencies:

```bash
python -m venv .venv
source .venv/bin/activate   # Linux / Mac
# .venv\Scripts\activate    # Windows
```

requirements.txt:

```bash
pip install -r requirements.txt
```

### 3. Run the Experiments

Each experiment is in its own folder or script:

| Experiment                                | Description                                                   |
|-------------------------------------------|---------------------------------------------------------------|
| exp1- Kafka basics                        | Produce & consume messages + offset manipulation              |
| exp2- Learn Retention of messages         | Inspect and modify topic retention policies.                  |
| exp3- Learn & use partitions by default   | Produce messages across multiple partitions (round-robin).    |
| exp4- Learn & use partitions with keys    | Produce messages with keys to control partitioning.           |
| exp5- Learn Replication                   | Configure topic replication and inspect ISR/fault-tolerance.  |

### 4. Notes for Running

- Start Kafka and Zookeeper containers first.
- Activate the Python virtual environment.
- Run each script in order to see the concepts in action.
- You can open multiple consumers to observe group behavior, partition assignment, and key-based ordering.
- Use `docker logs kafka` or `docker exec -it kafka bash` to inspect Kafka internals (e.g., topic partitions, replicas).

### 5. Portfolio Use

- These scripts and experiments can be used to demonstrate your understanding of Kafka:
  - Message ingestion and processing
  - Partitioning strategies and ordering guarantees
  - Message replay and retention policies
  - Replication and fault tolerance
- This README can also serve as a teaching note for newcomers to Kafka in a data engineering context.
