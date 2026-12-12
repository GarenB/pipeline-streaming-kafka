# Kafka Delivery Semantics Lab

> A Dockerized Apache Kafka project for experimenting with Kafka topic configuration, consumer groups, broker replication, and at-most-once, at-least-once, and exactly-once delivery semantics.

[![Kafka](https://img.shields.io/badge/Apache_Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Confluent Kafka](https://img.shields.io/badge/Confluent-Kafka_Client-2E5EFF)](https://github.com/confluentinc/confluent-kafka-python)
[![Kafdrop](https://img.shields.io/badge/Kafdrop-UI-FF7A59)](https://github.com/obsidiandynamics/kafdrop)

# Screenshots

![PrivateGPT Screenshot](images/img1.png)

![PrivateGPT Screenshot](images/img2.png)

## Overview

This project demonstrates how delivery semantics behave in Apache Kafka using a three-broker KRaft cluster and Python applications based on `confluent-kafka`.

The system publishes generated weather observations for ten French cities to the `weather` topic. Three consumers read the topic in the same consumer group, with configurable processing delays, allowing you to observe partition assignment and consumer lag.

## Features

- Three Kafka brokers running in KRaft mode
- A `weather` topic with 5 partitions and replication factor 3
- Automatic topic creation
- At-most-once, at-least-once, and exactly-once producers
- At-most-once, at-least-once, and exactly-once consumers
- Three-member Kafka consumer group
- Configurable consumer sleep intervals
- Kafdrop web interface for topics, partitions, brokers, and consumer activity
- Random broker pause/unpause script for failure testing
- JMX and Jolokia exposure for broker monitoring

## Architecture

```text
                         +-------------------+
                         | topic-init        |
                         | weather: 5 parts  |
                         | RF: 3             |
                         +---------+---------+
                                   |
                                   v
+----------------+       +-----------------------+
| init-producer  |------>| kafka-1  kafka-2      |
| weather JSON   |       | kafka-3  (KRaft)      |
+----------------+       +----------+------------+
                                   |
                                   v
                         +-------------------+
                         | weather topic     |
                         | 5 partitions      |
                         +---------+---------+
                                   |
             +---------------------+---------------------+
             |                     |                     |
      +------v------+       +------v------+       +------v------+
      | consumer-1  |       | consumer-2  |       | consumer-3  |
      | 3 seconds   |       | 5 seconds   |       | 9 seconds   |
      +-------------+       +-------------+       +-------------+
                    weather-group consumer group
```

## Prerequisites

- Docker Desktop or Docker Engine
- Docker Compose v2
- Git Bash or WSL

## Start the Project

From the project root:

```bash
docker compose up -d --build
```

Wait for the containers to start, then open Kafdrop:

```text
http://localhost:9000
```

## Stop the Project

Stop containers while keeping Docker volumes:

```bash
docker compose down
```

Stop containers and remove the project resources:

```bash
docker compose down -v
```

## Topic Configuration

The `topic-init` service creates the following topic:

| Property           |     Value |
| ------------------ | --------: |
| Name               | `weather` |
| Partitions         |         5 |
| Replication factor |         3 |

Topic creation is implemented in `topic-init/create-topic.sh` using the Kafka CLI:

```bash
kafka-topics.sh \
  --create \
  --if-not-exists \
  --topic weather \
  --bootstrap-server kafka-1:9092 \
  --partitions 5 \
  --replication-factor 3
```

The script waits for Kafka to become reachable before attempting creation.

### Replication and Availability

- **Partitions** divide the topic into independently stored ordered logs. More partitions allow more parallelism.
- **Replication factor 3** creates three copies of every partition, one on the leader and two on followers.
- **ISR** (In-Sync Replicas) is the set of replicas that are sufficiently synchronized with the partition leader.
- **min.insync.replicas** is the minimum number of in-sync replicas required for a write to be acknowledged with `acks=all`.
- The default broker-level value is typically `1`, but the exact cluster default should be checked on the Kafka version used.
- Common practice is to set `min.insync.replicas` to `2` for a replication factor of `3`, so a single replica failure cannot make the topic unavailable while preserving some fault tolerance.

The topic may be created by the script, the Kafka CLI, Kafka Admin API, or an infrastructure-as-code tool. This project uses a Docker initialization container because it is reproducible and starts with the cluster.

## Weather Message Format

The producers generate JSON messages such as:

```json
{
  "city": "Paris",
  "temperature": 18.4,
  "ts": 1765552897
}
```

The city name is used as the Kafka message key. Because Kafka uses consistent hashing for keys, messages for the same city are generally sent to the same partition.

## Selecting Producer and Consumer Semantics

Change the Dockerfiles and rebuild when you want to test another implementation.

### Producer

Edit `init-producer/Dockerfile`:

```dockerfile
COPY producer-at-least-once.py .
CMD ["python", "producer-at-least-once.py"]
```

Available files:

| File                        | Semantics                          |
| --------------------------- | ---------------------------------- |
| `producer-at-most-once.py`  | `acks=0`, no retries               |
| `producer-at-least-once.py` | `acks=all`, retries enabled        |
| `producer-exactly-once.py`  | Idempotence and Kafka transactions |

Then run:

```bash
docker compose up -d --build init-producer
docker compose logs -f init-producer
```

To regenerate 10,000 messages, recreate the producer container:

```bash
docker compose rm -sf init-producer
docker compose up -d --build init-producer
```

### Consumer

Edit `init-consumer/Dockerfile`:

```dockerfile
COPY consumer-at-least-once.py .
CMD ["python", "consumer-at-least-once.py"]
```

Available files:

| File                        | Semantics                                 |
| --------------------------- | ----------------------------------------- |
| `consumer-at-most-once.py`  | Commit before processing                  |
| `consumer-at-least-once.py` | Process before commit                     |
| `consumer-exactly-once.py`  | Commit offsets inside a Kafka transaction |

Then rebuild and restart all consumers:

```bash
docker compose up -d --build consumer-1 consumer-2 consumer-3
```

## Delivery Semantics

### At Most Once

The producer uses `acks=0`, `retries=0`, and disables idempotence. It does not wait for a broker acknowledgement.

- Advantage: lowest latency and lowest acknowledgement overhead
- Risk: broker, network, or process failures can lose messages
- Consumer behavior: offsets are committed before processing

### At Least Once

The producer uses `acks=all` and retries delivery failures. Idempotence is disabled.

- Advantage: writes are unlikely to be lost after a successful acknowledgement
- Risk: retries can reproduce the same record as duplicates
- Consumer behavior: each record is processed before its offset is committed

The at-least-once consumer may process a record twice if it crashes between processing and the offset commit.

### Exactly Once

The producer enables idempotence, uses `acks=all`, retries aggressively, and uses a stable `transactional.id`. Records are written in a transaction and committed as one atomic unit.

The exactly-once consumer:

- Disables automatic offset commits
- Uses `isolation.level=read_committed`
- Starts a Kafka transaction
- Sends consumer offsets to the transaction
- Commits the transaction and offsets atomically

This Kafka-to-Kafka offset pattern prevents repeated offset delivery after the transaction is committed. Exactly-once guarantees end to end still require external systems to support deduplication or transactional writes.

## Consumer Group

The Docker Compose file starts three consumers in the `weather-group` group:

| Consumer     |     Configured delay |
| ------------ | -------------------: |
| `consumer-1` | 3 seconds per record |
| `consumer-2` | 5 seconds per record |
| `consumer-3` | 9 seconds per record |

Each consumer has a 5-partition topic to work with. Consumer instances in one group share partitions: partitions are assigned across active members rather than each consumer reading every partition.

Changing `SLEEP_INTERVAL` changes the configured delay. Observe:

- Which partitions are assigned to each consumer
- The group rebalance when a consumer stops or starts
- Per-partition lag in Kafdrop or with Kafka CLI tools

The slower consumers generally have more lag if the producer generates records faster than they can process them.

## Broker Failure Test

The repository includes `suspend_random_broker_loop.sh`. It randomly pauses one of `kafka-1`, `kafka-2`, or `kafka-3` for 60 seconds, waits for it to resume, and repeats after another 60-second interval.

Run it in Git Bash or WSL:

```bash
chmod +x suspend_random_broker_loop.sh
bash suspend_random_broker_loop.sh
```

Stop the script with `Ctrl+C`.

To pause and resume a specific broker manually:

```bash
docker pause kafka-2
docker unpause kafka-2
```

Observe producer acknowledgements, broker leadership changes, consumer reassignment, and lag. With a replication factor of 3, a paused broker can be replaced by an in-sync replica for affected partition leadership.

## Docker Services and Ports

| Service               |   Host port | Purpose                 |
| --------------------- | ----------: | ----------------------- |
| `kafka-1`             |        9092 | Kafka external listener |
| `kafka-2`             |        9094 | Kafka external listener |
| `kafka-3`             |        9096 | Kafka external listener |
| `kafdrop`             |        9000 | Kafka web UI            |
| `kafka-1` JMX/Jolokia | 9991 / 8778 | Monitoring              |
| `kafka-2` JMX/Jolokia | 9992 / 8779 | Monitoring              |
| `kafka-3` JMX/Jolokia | 9993 / 8780 | Monitoring              |

## Environment Variables

The Python containers use these variables:

| Variable         | Default                                 | Used by                      |
| ---------------- | --------------------------------------- | ---------------------------- |
| `BROKER`         | `kafka-1:9092`                          | Producers                    |
| `KAFKA_BROKER`   | `kafka-1:9092`                          | Topic initializer            |
| `TOPIC`          | `weather`                               | Producers and consumers      |
| `GROUP_ID`       | `weather-group`                         | Consumers                    |
| `CLIENT_ID`      | Random consumer ID                      | Consumers                    |
| `SLEEP_INTERVAL` | `1`                                     | Consumers                    |
| `TXN_ID`         | A stable producer or random consumer ID | Exactly-once implementations |
