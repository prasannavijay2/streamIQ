# StreamIQ — Apache Kafka Infrastructure Architecture

## 1. Kafka Architecture Overview

Apache Kafka acts as the central event streaming backbone of StreamIQ. Instead of coupling the feedback generator, AI processor, database writer, and real-time dashboard directly together, every stage communicates asynchronously through durable Kafka topics:

```text
Synthetic Generator ──► [raw-feedback] ──► AI Consumer (Groq) ──► [analyzed-feedback] ──► Dashboard / DB
                                                  │
                                                  ▼ (on processing failure)
                                            [feedback-dlq]
```

This decoupling lets producers and consumers scale independently, buffer traffic spikes, and replay events if downstream processing needs to be re-run.

---

## 2. KRaft Mode (No ZooKeeper)

StreamIQ uses **Apache Kafka 4.0.0 in KRaft (Kafka Raft) mode**.

- Historically, Kafka required a separate **Apache ZooKeeper** cluster to store cluster metadata, elect leaders, and track broker state.
- **KRaft** replaces ZooKeeper with an internal Raft consensus protocol built directly into Kafka.
- In our single-node local setup (`KAFKA_NODE_ID=1`, `KAFKA_PROCESS_ROLES="broker,controller"`), one container acts as both the **broker** (serving client produce/consume requests) and the **controller** (managing metadata and partitions).
- Benefits: fewer containers, faster startup, simpler configuration, and alignment with modern Kafka 4.x (where ZooKeeper is removed).

---

## 3. Internal vs. External Listeners

Kafka separates **how it binds network sockets** (`KAFKA_LISTENERS`) from **what addresses it advertises to clients** (`KAFKA_ADVERTISED_LISTENERS`):

| Listener Name | Port | Used By | Advertised Address |
| :--- | :--- | :--- | :--- |
| `PLAINTEXT` | `29092` | Docker containers on `streamiq-network` (e.g., `kafka-ui`, `kafka-init`) | `kafka:29092` |
| `PLAINTEXT_HOST` | `9092` | Host machine apps (Python `confluent-kafka`, FastAPI, CLI on Windows) | `localhost:9092` |
| `CONTROLLER` | `29093` | Internal KRaft controller quorum (`1@kafka:29093`) | Internal only |

**Why this matters:**
- A container inside Docker cannot reach the broker at `localhost:9092` because `localhost` inside a container refers to itself. It connects via Docker DNS at `kafka:29092`.
- Meanwhile, Python scripts running on your Windows host cannot resolve the Docker service name `kafka`, so they connect to `localhost:9092` (bound to `127.0.0.1:9092`).

---

## 4. Topics, Partitions, and Offsets

Automatic topic creation is **disabled** (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`) so all topics have explicit, predictable schemas and partition counts:

| Topic | Partitions | Replication Factor | Purpose |
| :--- | :---: | :---: | :--- |
| `raw-feedback` | 3 | 1 | Raw synthetic customer feedback events awaiting AI analysis |
| `analyzed-feedback` | 3 | 1 | Enriched feedback events (sentiment, urgency, category, summary) |
| `feedback-dlq` | 1 | 1 | Dead-Letter Queue for malformed or failed messages |

- **Topic:** A named stream of records (similar to a log or table).
- **Partition:** An ordered, append-only log inside a topic. Having **3 partitions** on `raw-feedback` and `analyzed-feedback` allows up to 3 consumers in the same consumer group to process events in parallel.
- **Offset:** A monotonically increasing integer ID assigned to each message within a partition (`0, 1, 2, ...`). Consumers track their position by committing offsets.

---

## 5. Consumer Groups

- StreamIQ uses the consumer group `ai-processing-group` (`KAFKA_CONSUMER_GROUP`).
- Within a consumer group, Kafka distributes topic partitions across active consumer instances so each message is processed **once per group**.
- If a consumer restarts, it resumes from its last committed offset in Kafka's internal `__consumer_offsets` topic.

---

## 6. Docker Networking and Persistent Volumes

- **Network (`streamiq-network`):** A dedicated Docker bridge network allows `streamiq-kafka`, `streamiq-kafka-init`, and `streamiq-kafka-ui` to communicate by service name (`kafka:29092`).
- **Port Binding (`127.0.0.1`):** Both `9092` (Kafka) and `8080` (Kafka UI) are bound to `127.0.0.1` so they are accessible only from your local machine and not exposed on external network interfaces.
- **Volume (`streamiq_kafka_data`):** Mounted at `/var/lib/kafka/data` (`KAFKA_LOG_DIRS`), ensuring topics, offsets, and messages survive container restarts (`docker compose down` followed by `docker compose up -d`).

---

## 7. Starting and Stopping Kafka

From the project root (`StreamIQ/`):

```powershell
# Start Kafka, run idempotent topic initialization, and start Kafka UI
docker compose up -d

# Check container status and health
docker compose ps

# Stop containers (preserves persistent volume data)
docker compose down
```

- **Kafka UI:** Open [http://localhost:8080](http://localhost:8080) in your browser to inspect brokers, topics, partitions, consumer groups, and messages.

---

## 8. Why Replication Factor 1 Is Only for Local POC

- In this local setup, there is only **1 Kafka broker**, so the maximum possible replication factor is **1** (a single copy of each partition, plus single-node settings for `__consumer_offsets` and transaction logs).
- **In production**, replication factor 1 has **no fault tolerance**: if the single broker fails or its disk is lost, data becomes unavailable.
- Production Kafka clusters run **at least 3 brokers** with `replication-factor=3` and `min.insync.replicas=2` so the cluster can survive broker failures without data loss.
