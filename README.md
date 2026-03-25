# Real-Time Fraud Detection — Phase 1 (Innate Layer)

A fully open-source, Docker-based real-time fraud detection pipeline. No paid services. Single command to start.

```
MongoDB → Debezium → Kafka → Flink → Kafka → ClickHouse → Grafana
                               ↑
                    Kafka [blacklist topic]
```

Every transaction is evaluated against 6 fraud rules by Apache Flink before it clears. Decisions are persisted in ClickHouse and visible on a Grafana analyst dashboard within 10 seconds.

---

## Quick Start

```bash
# 1. Start the stack
make up

# 2. Wait ~30s for services to become healthy, then check
make status

# 3. Seed MongoDB with sample transactions (includes fraud patterns)
make seed

# 4. Register the Debezium CDC connector
make connector

# 5. Watch transactions flow through Kafka
make consume-transactions
```

Open the Flink UI: http://localhost:8081
Open Grafana: http://localhost:3000 (admin / admin)

---

## Architecture

### Why this stack?

The core problem with most "real-time" fraud detection systems: ingestion is real-time but aggregation is batch. A 30-minute aggregation window makes real-time ingestion meaningless for fraud detection.

This stack is real-time at every stage:
- **Debezium** captures MongoDB changes in milliseconds (CDC, not polling)
- **Flink** evaluates rules with stateful in-memory windows (no batch jobs, no external state store for rolling averages)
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
- No Zookeeper — KRaft mode is Kafka's built-in consensus protocol (available since Kafka 2.8, stable since 3.3). One fewer container, simpler startup.
- ClickHouse `ulimits` removed — Docker Desktop on macOS ignores them and emits warnings. Default limits are fine for local development.

**Internal vs external Kafka address:**
- From inside Docker (Flink, Debezium, ClickHouse): `kafka:9092`
- From your host machine (scripts, console consumer): `localhost:29092`

---

## MongoDB — What You Need to Know

### Replica set
MongoDB must run in replica set mode for Debezium to work. Debezium reads the **oplog** — a special capped collection that MongoDB uses internally to replicate changes between nodes. Without a replica set, there is no oplog.

The `mongo-init` container in Docker Compose runs `rs.initiate()` automatically on first startup.

### The oplog is a capped collection
The oplog has a fixed maximum size. When it fills, older entries are evicted. If Debezium falls behind the eviction window (e.g. after a long pause or restart), those events are gone permanently — Debezium will throw an `InvalidResumeTokenError` and stop.

**How we monitor this:** Debezium sends a heartbeat event to `debezium-heartbeat.fraud` every 10 seconds even when no transactions arrive. If that heartbeat goes stale, a Grafana alert fires — you know before events are lost, not after.

### Verify replica set
```bash
mongosh mongodb://localhost:27017 --eval "rs.status()"
```

---

## Debezium — What You Need to Know

Debezium is a **Change Data Capture** (CDC) tool. Instead of polling the database for changes, it reads MongoDB's oplog directly — the same stream MongoDB uses for replication. This gives you sub-10ms event delivery with zero load on the application.

### How it works
1. Debezium connects to the MongoDB replica set
2. It reads the oplog, translating each insert/update/delete into a Kafka message
3. The message contains the full document state after the change (not just the diff)

### Topics created by this connector
- `fraud.fraud_detection.transactions` — one message per transaction insert/update
- `debezium-heartbeat.fraud` — heartbeat every 10 seconds

### Register the connector
The connector is not registered automatically on startup. Run once after the stack is healthy:
```bash
make connector
# or directly:
curl -X POST -H "Content-Type: application/json" \
  --data @config/debezium/mongodb-connector.json \
  http://localhost:8083/connectors
```

Check connector status:
```bash
curl http://localhost:8083/connectors/mongodb-fraud-connector/status | python3 -m json.tool
```

---

## Kafka — What You Need to Know

Kafka is the event backbone. Every service communicates through Kafka topics — nothing talks to anything else directly.

### Two listener addresses
Kafka is configured with two listeners so it works both inside Docker and from your host machine:

| From | Address |
|------|---------|
| Inside Docker (Flink, Debezium, ClickHouse) | `kafka:9092` |
| From your machine (console consumer, scripts) | `localhost:29092` |

### Consume a topic from your machine
```bash
# Transactions (from Debezium)
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 \
  --topic fraud.fraud_detection.transactions \
  --from-beginning

# Fraud decisions (from Flink — available after Epic 2)
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 \
  --topic fraud-decisions \
  --from-beginning

# Heartbeat (to verify Debezium is alive)
make consume-heartbeat
```

---

## Flink — What You Need to Know

_(Flink job implementation is Epic 2. This section covers the infrastructure set up in Epic 1.)_

Apache Flink is a **stream processing** framework. It reads from Kafka, processes events continuously, and writes results back to Kafka.

**Key concepts for this project:**
- **DataStream** — an unbounded sequence of events (like a Kafka topic, but in memory)
- **Keyed state** — state partitioned per user/card (e.g. velocity counter per user_id)
- **BroadcastState** — state shared across all workers (e.g. the blacklist)
- **Exactly-once** — Flink + Kafka configured so every transaction produces exactly one decision

**Flink UI:** http://localhost:8081 — shows running jobs, task graphs, checkpoints, and backpressure.

**Parallelism:** Set to 1 for Phase 1. This means one Flink worker processes all events sequentially. Increase when scaling horizontally.

---

## ClickHouse — What You Need to Know

_(Schema and ingestion pipelines are Epic 3. This section covers the ClickHouse instance set up in Epic 1.)_

ClickHouse is a **column-oriented OLAP database** — designed for fast analytical queries, not transactional writes. It's the right choice here because Grafana needs to aggregate millions of rows (group by rule, count by verdict, trend over time) in under 10 seconds.

**Key differences from Postgres/Snowflake:**
- `ORDER BY` in ClickHouse is a **physical sort key** (data is stored sorted on disk), not just an index hint
- `PARTITION BY` splits data into separate files on disk — Grafana time-range filters hit one partition, skipping all others
- `LowCardinality(String)` is dictionary encoding — fast and compact for fields with few distinct values (like verdict: ALLOW/BLOCK/etc.)

**Connect:**
```bash
# HTTP interface (simple queries)
curl http://localhost:8123 --data "SELECT version()"

# Native client (full SQL)
docker exec -it clickhouse clickhouse-client
```

---

## Seed Data — Fraud Patterns Included

The seed script (`make seed`) creates 98 transactions including three intentional fraud patterns for testing rules in Epic 2:

| Pattern | What it tests | Who |
|---------|--------------|-----|
| 6 transactions in 30s | Velocity Check (Rule 1) | `user_velocity_test` |
| 10 normal txns then $750 spike | Amount Anomaly (Rule 2) | `user_amount_anomaly_test` |
| Known-fraud device ID | Blacklist Match (Rule 3) | `device_fraud_001` |

---

## Epic Progress

- [x] **Epic 1** — Live Transaction Capture (this repo, current state)
- [ ] **Epic 2** — Fraud Decision Engine (Flink rules)
- [ ] **Epic 3** — Persistent Audit Trail (ClickHouse schema + pipelines)
- [ ] **Epic 4** — Analyst Dashboard (Grafana panels + alerts)

---

## Makefile Reference

```
make up               Start all services
make down             Stop all services (keep data)
make wipe             Stop and delete all data volumes
make seed             Seed MongoDB with sample transactions
make connector        Register Debezium connector
make status           Show container health
make logs             Tail all logs
make consume-transactions   Watch transactions flowing through Kafka
make consume-heartbeat      Watch Debezium heartbeat topic
```
