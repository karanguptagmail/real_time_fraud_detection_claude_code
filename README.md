# Real-Time Fraud Detection — Phase 1 (Innate Layer)

A fully open-source, Docker-based real-time fraud detection pipeline. No paid services. Single command to start.

```
MongoDB → Debezium → Kafka → Flink → Kafka → ClickHouse → Grafana
                               ↑
                    Kafka [blacklist topic]
```

Every transaction is evaluated against 6 fraud rules by Apache Flink before it clears. Decisions are persisted in ClickHouse and visible on a Grafana analyst dashboard within 10 seconds.

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
- Docker Compose v2 (bundled with Docker Desktop)
- Python 3.8+ (for the seed script)
- macOS 12+ — Intel or Apple Silicon (M1/M2/M3), both supported

**Verify Docker is ready:**
```bash
docker --version        # Docker version 24.x or higher
docker compose version  # Docker Compose version v2.x or higher
docker info             # Should not show errors
```

**Recommended resources in Docker Desktop settings:**
- CPUs: 4+
- Memory: 8 GB+
- Disk: 20 GB+

---

## Quick Start

```bash
# 1. Start all services
make up

# 2. Wait ~60s for everything to become healthy, then verify
make status

# 3. Seed MongoDB with sample transactions (includes fraud patterns)
make seed

# 4. Register the Debezium CDC connector (run once)
make connector

# 5. Watch transactions flowing through Kafka (Ctrl+C to stop)
make consume-transactions
```

**Service URLs once running:**

| Service | URL | Credentials |
|---------|-----|-------------|
| Flink UI | http://localhost:8081 | — |
| Grafana | http://localhost:3000 | admin / admin |
| ClickHouse HTTP | http://localhost:8123 | — |
| Kafka Connect REST | http://localhost:8083 | — |
| MongoDB | mongodb://localhost:27017 | — |

---

## Docker Commands — Full Reference

This section covers every Docker operation you will need day-to-day.

### Starting and Stopping the Stack

```bash
# Start all services in the background (detached mode)
docker compose up -d

# Start and stream all logs to the terminal (useful for debugging startup)
docker compose up

# Start a single service only
docker compose up -d mongodb
docker compose up -d kafka
docker compose up -d kafka-connect

# Stop all services (containers stop, data volumes are preserved)
docker compose down

# Stop a single service
docker compose stop kafka-connect
docker compose stop flink-taskmanager

# Start a stopped service (without recreating it)
docker compose start kafka-connect

# Restart a single service (stop + start)
docker compose restart kafka-connect
docker compose restart flink-jobmanager
```

### Wiping Data

```bash
# Stop all services AND delete all data volumes (full reset)
# Use this when you want a clean slate — all MongoDB data, Kafka offsets,
# ClickHouse tables, and Grafana config will be deleted.
docker compose down -v

# Remove a specific volume (e.g. just MongoDB data)
docker volume rm real-time-fraud-detection_mongodb_data

# List all volumes created by this project
docker volume ls | grep real-time-fraud-detection
```

> **Warning:** `docker compose down -v` is irreversible. All data is gone. Re-run `make seed` and `make connector` after a wipe.

### Checking Status and Health

```bash
# Show all containers and their health status
docker compose ps

# Show only running containers (shorter output)
docker ps --filter name=fraud

# Check if a specific service is healthy
docker inspect --format='{{.State.Health.Status}}' mongodb
docker inspect --format='{{.State.Health.Status}}' kafka
docker inspect --format='{{.State.Health.Status}}' kafka-connect
docker inspect --format='{{.State.Health.Status}}' clickhouse

# Show resource usage (CPU, memory, network) for all containers
docker stats

# Show resource usage for a specific container
docker stats kafka clickhouse flink-taskmanager
```

### Reading Logs

```bash
# Tail logs for all services (Ctrl+C to stop)
docker compose logs -f

# Tail logs for a single service
docker compose logs -f kafka-connect
docker compose logs -f flink-taskmanager
docker compose logs -f mongodb

# Show the last 100 lines for a service (no follow)
docker compose logs --tail=100 kafka-connect

# Show logs with timestamps
docker compose logs -f --timestamps kafka-connect

# Show logs since a specific time
docker compose logs --since="2024-01-01T10:00:00" kafka-connect

# Search logs for errors (pipe to grep)
docker compose logs kafka-connect 2>&1 | grep -i error
docker compose logs kafka-connect 2>&1 | grep -i "mongodb-fraud-connector"
```

### Opening a Shell Inside a Container

Sometimes you need to get inside a container to inspect its state, run a query, or debug a problem.

```bash
# Open a shell in MongoDB and start the Mongo shell
docker exec -it mongodb mongosh

# Open a shell in ClickHouse and start the ClickHouse client
docker exec -it clickhouse clickhouse-client

# Open a bash shell in any container
docker exec -it kafka bash
docker exec -it kafka-connect bash
docker exec -it flink-jobmanager bash

# Run a one-off command inside a container without opening a full shell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
docker exec clickhouse clickhouse-client --query "SELECT version()"
docker exec mongodb mongosh --eval "db.runCommand('ping')"
```

### Rebuilding and Updating Images

```bash
# Pull the latest version of all images
docker compose pull

# Pull the latest version of a specific image
docker compose pull kafka
docker compose pull clickhouse

# Recreate a container after pulling a new image
docker compose up -d --no-deps kafka
docker compose up -d --no-deps clickhouse

# Force recreate all containers (does not delete volumes)
docker compose up -d --force-recreate
```

### Networking

```bash
# List all Docker networks
docker network ls

# Inspect the fraud-net network (see which containers are on it)
docker network inspect real-time-fraud-detection_fraud-net

# Test connectivity between containers
# (e.g. can kafka-connect reach kafka?)
docker exec kafka-connect curl -sf http://kafka:9092 || echo "TCP check only"
docker exec kafka-connect curl -sf http://kafka-connect:8083/connectors
```

### Volumes

```bash
# List all volumes for this project
docker volume ls | grep real-time-fraud-detection

# Inspect a volume (shows its mount path on the host)
docker volume inspect real-time-fraud-detection_mongodb_data
docker volume inspect real-time-fraud-detection_clickhouse_data

# Remove a single volume (service must be stopped first)
docker compose stop mongodb
docker volume rm real-time-fraud-detection_mongodb_data
```

---

## Service-Specific Commands

### MongoDB

```bash
# Open the Mongo shell
docker exec -it mongodb mongosh

# Run a query without opening a shell
docker exec -it mongodb mongosh fraud_detection --eval "db.transactions.countDocuments()"
docker exec -it mongodb mongosh fraud_detection --eval "db.transactions.findOne()"

# Check replica set status (required for Debezium)
docker exec -it mongodb mongosh --eval "rs.status()"

# Tail the oplog (the stream Debezium reads from)
docker exec -it mongodb mongosh local --eval "db.oplog.rs.find().sort({'\$natural':-1}).limit(5)"
```

### Kafka

```bash
# List all topics
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

# Describe a topic (partitions, replication, offsets)
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe --topic fraud.fraud_detection.transactions

# Consume a topic from the beginning (Ctrl+C to stop)
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic fraud.fraud_detection.transactions \
  --from-beginning

# Consume fraud decisions (available after Epic 2)
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic fraud-decisions \
  --from-beginning

# Consume heartbeat topic (check Debezium is alive)
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic debezium-heartbeat.fraud \
  --from-beginning

# Check consumer group lag (how far behind a consumer is)
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group debezium-connect-group
```

### Kafka Connect (Debezium)

```bash
# List registered connectors
curl -s http://localhost:8083/connectors | python3 -m json.tool

# Check connector status (should be RUNNING)
curl -s http://localhost:8083/connectors/mongodb-fraud-connector/status \
  | python3 -m json.tool

# Register the connector (run once after stack starts)
curl -X POST -H "Content-Type: application/json" \
  --data @config/debezium/mongodb-connector.json \
  http://localhost:8083/connectors

# Restart a failed connector
curl -X POST http://localhost:8083/connectors/mongodb-fraud-connector/restart

# Delete a connector (to re-register from scratch)
curl -X DELETE http://localhost:8083/connectors/mongodb-fraud-connector

# Check available connector plugins
curl -s http://localhost:8083/connector-plugins | python3 -m json.tool
```

### ClickHouse

```bash
# Open the ClickHouse client
docker exec -it clickhouse clickhouse-client

# Run a query without opening the client
docker exec clickhouse clickhouse-client \
  --query "SELECT version()"

docker exec clickhouse clickhouse-client \
  --query "SHOW DATABASES"

docker exec clickhouse clickhouse-client \
  --query "SHOW TABLES FROM fraud_detection"

# Via HTTP interface (simpler, useful in scripts)
curl http://localhost:8123 --data "SELECT version()"
curl http://localhost:8123 --data "SHOW TABLES FROM fraud_detection"
```

### Flink

```bash
# Open the Flink UI in your browser
open http://localhost:8081

# List running Flink jobs via REST API
curl -s http://localhost:8081/jobs | python3 -m json.tool

# Check Flink cluster overview
curl -s http://localhost:8081/overview | python3 -m json.tool

# Tail Flink TaskManager logs (where your job output appears)
docker compose logs -f flink-taskmanager

# Tail Flink JobManager logs
docker compose logs -f flink-jobmanager
```

---

## Startup Order and Dependencies

Services have dependencies — some cannot start until others are healthy. This is handled automatically by Docker Compose `depends_on` with `condition: service_healthy`.

Expected startup sequence:
```
1. mongodb        (30s to become healthy — replica set init takes a moment)
2. mongo-init     (runs rs.initiate(), exits immediately after)
3. kafka          (30s to become healthy — KRaft leader election)
4. kafka-connect  (60s — waits for kafka + mongodb, then loads plugins)
5. flink-jobmanager + flink-taskmanager  (fast, ~10s)
6. clickhouse     (fast, ~10s)
7. grafana        (waits for clickhouse, ~15s)
```

Total cold start: ~60–90 seconds. Use `make status` to confirm all services are healthy before proceeding.

If a service is stuck in `starting` or `unhealthy`, check its logs:
```bash
docker compose logs --tail=50 kafka-connect
```

---

## Common Problems and Fixes

**`kafka-connect` keeps restarting**
Kafka Connect waits for Kafka to be fully ready. If it starts before Kafka is healthy it will fail and retry. Wait 60–90 seconds and check `make status` again.

```bash
docker compose logs --tail=30 kafka-connect
```

**`mongo-init` exited with code 1**
The replica set may already be initialised (happens on second `docker compose up`). This is harmless — check the logs to confirm.
```bash
docker compose logs mongo-init
# Expected on second run: "MongoServerError: already initialized"
```

**Connector status is `FAILED` not `RUNNING`**
```bash
# Check the error
curl -s http://localhost:8083/connectors/mongodb-fraud-connector/status | python3 -m json.tool

# Most common cause: MongoDB replica set not ready yet. Delete and re-register:
curl -X DELETE http://localhost:8083/connectors/mongodb-fraud-connector
make connector
```

**`make seed` fails with "Could not connect to MongoDB"**
MongoDB or its replica set isn't ready. Wait a few more seconds and retry.
```bash
docker inspect --format='{{.State.Health.Status}}' mongodb  # Should be "healthy"
make seed
```

**Port already in use**
Another process on your machine is using one of the ports (27017, 29092, 8083, 8081, 8123, 3000).
```bash
# Find what's using a port (e.g. 27017)
lsof -i :27017

# Kill it if needed
kill -9 <PID>
```

---

## Architecture

### Why this stack?

The core problem with most "real-time" fraud detection systems: ingestion is real-time but aggregation is batch. A 30-minute aggregation window makes real-time ingestion meaningless for fraud detection.

This stack is real-time at every stage:
- **Debezium** captures MongoDB changes in milliseconds (CDC, not polling)
- **Flink** evaluates rules with stateful in-memory windows (no batch jobs, no external state store)
- **ClickHouse** ingests from Kafka continuously via its native Kafka engine
- **Grafana** queries ClickHouse with auto-refresh — dashboard reflects decisions within 10 seconds

### Service map

| Service | Container | Port | Purpose |
|---------|-----------|------|---------|
| MongoDB | `mongodb` | 27017 | Transaction source of truth |
| Kafka (KRaft) | `kafka` | 29092 (host) / 9092 (internal) | Event backbone — no Zookeeper needed |
| Kafka Connect + Debezium | `kafka-connect` | 8083 | CDC connector host |
| Flink JobManager | `flink-jobmanager` | 8081 | Job coordination + UI |
| Flink TaskManager | `flink-taskmanager` | — | Rule execution |
| ClickHouse | `clickhouse` | 8123 (HTTP) / 9000 (native) | Audit + analytics store |
| Grafana | `grafana` | 3000 | Analyst dashboard |

**macOS compatibility notes:**
- `apache/kafka:3.7.0` in KRaft mode — native arm64 image, works on Apple Silicon without Rosetta emulation. Confluent Kafka images (`cp-kafka`) have known issues on M1/M2 Macs.
- No Zookeeper — KRaft is Kafka's built-in consensus protocol, stable since Kafka 3.3. One fewer container.
- ClickHouse `ulimits` removed — Docker Desktop on macOS ignores them and emits warnings. Default limits are fine for local development.

**Internal vs external Kafka address:**
- From inside Docker (Flink, Debezium, ClickHouse): `kafka:9092`
- From your host machine (scripts, console consumer): `localhost:29092`

---

## Technology Notes

### MongoDB — Replica Set and the Oplog

MongoDB must run in replica set mode for Debezium to work. Debezium reads the **oplog** — a special capped collection MongoDB uses internally to replicate changes between nodes. Without a replica set, there is no oplog.

The `mongo-init` container runs `rs.initiate()` automatically on first startup.

**The oplog is a capped collection** — fixed size, older entries evicted when full. If Debezium falls behind the eviction window after a restart or pause, those events are gone permanently. Debezium throws `InvalidResumeTokenError` and stops.

How we monitor this: Debezium sends a heartbeat to `debezium-heartbeat.fraud` every 10 seconds even when no transactions arrive. If it goes stale, a Grafana alert fires — you know before losing events, not after.

### Debezium — Change Data Capture

Debezium reads MongoDB's oplog directly instead of polling. This gives sub-10ms event delivery with zero extra load on the application. Each oplog entry becomes a Kafka message containing the full document after the change.

Topics created by this connector:
- `fraud.fraud_detection.transactions` — one message per insert/update
- `debezium-heartbeat.fraud` — heartbeat every 10 seconds

### Kafka — Two Listener Addresses

Kafka is configured with two listeners:

| From | Address |
|------|---------|
| Inside Docker (Flink, Debezium, ClickHouse) | `kafka:9092` |
| From your Mac (console consumer, scripts) | `localhost:29092` |

### Flink — Key Concepts

- **DataStream** — an unbounded sequence of events, like a Kafka topic in memory
- **Keyed state** — state partitioned per user/card (e.g. velocity counter per `user_id`)
- **BroadcastState** — state shared across all parallel workers (e.g. the blacklist)
- **Exactly-once** — Flink + Kafka configured so every transaction produces exactly one decision
- **Parallelism 1** — single worker for Phase 1. Increase when scaling horizontally.

Flink UI at http://localhost:8081 shows running jobs, task graphs, checkpoints, and backpressure.

### ClickHouse — Key Concepts

Column-oriented OLAP database — fast for analytical aggregations, not transactional writes.

- `ORDER BY` is a **physical sort key** — data is stored sorted on disk, not just indexed
- `PARTITION BY` splits data into separate files — time-range filters skip irrelevant partitions
- `LowCardinality(String)` — dictionary encoding for fields with few distinct values (verdict, rule_triggered)

**Critical:** ClickHouse's Kafka table engine is a queue reader, not a storage table. Querying it directly consumes and discards messages. Always query the MergeTree target tables. (Covered in detail in Epic 3.)

---

## Seed Data — Fraud Patterns Included

`make seed` creates 98 transactions including three intentional fraud patterns for testing rules in Epic 2:

| Pattern | What it tests | Identifier |
|---------|--------------|------------|
| 6 transactions in 30s | Velocity Check (Rule 1) | `user_velocity_test` |
| 10 normal txns then $750 spike | Amount Anomaly (Rule 2) | `user_amount_anomaly_test` |
| Known-fraud device ID | Blacklist Match (Rule 3) | `device_fraud_001` |

---

## Epic Progress

- [x] **Epic 1** — Live Transaction Capture
- [ ] **Epic 2** — Fraud Decision Engine (Flink rules)
- [ ] **Epic 3** — Persistent Audit Trail (ClickHouse schema + pipelines)
- [ ] **Epic 4** — Analyst Dashboard (Grafana panels + alerts)

---

## Makefile Reference

```
make up                     Start all services (detached)
make down                   Stop all services (keep volumes)
make wipe                   Stop all services and delete all volumes

make seed                   Seed MongoDB with sample transactions
make connector              Register Debezium connector with Kafka Connect

make status                 Show health of all containers
make logs                   Tail logs for all services
make logs-kafka             Tail Kafka Connect logs only

make consume-transactions   Watch transactions topic (Ctrl+C to stop)
make consume-heartbeat      Watch Debezium heartbeat topic (Ctrl+C to stop)
```
