.PHONY: up down wipe seed connector status logs help

# ─── Default ──────────────────────────────────────────────────────────────────
help:
	@echo ""
	@echo "Real-Time Fraud Detection — Phase 1"
	@echo ""
	@echo "Usage:"
	@echo "  make up          Start all services (detached)"
	@echo "  make down        Stop all services (keep volumes)"
	@echo "  make wipe        Stop all services and delete all volumes"
	@echo "  make seed        Seed MongoDB with sample transactions"
	@echo "  make connector   Register the Debezium MongoDB connector"
	@echo "  make status      Show health of all running containers"
	@echo "  make logs        Tail logs for all services"
	@echo "  make logs-kafka  Tail Kafka Connect logs only"
	@echo ""
	@echo "Service URLs:"
	@echo "  MongoDB       mongodb://localhost:27017"
	@echo "  Kafka         localhost:29092 (from host)"
	@echo "  Kafka Connect http://localhost:8083"
	@echo "  Flink UI      http://localhost:8081"
	@echo "  ClickHouse    http://localhost:8123"
	@echo "  Grafana       http://localhost:3000  (admin / admin)"
	@echo ""

# ─── Stack lifecycle ──────────────────────────────────────────────────────────
up:
	docker compose up -d
	@echo ""
	@echo "Stack starting. Check status with: make status"
	@echo "Allow ~60s for all services to become healthy (Kafka Connect is the slowest)."

down:
	docker compose down

wipe:
	docker compose down -v
	@echo "All volumes deleted."

# ─── Data ─────────────────────────────────────────────────────────────────────
seed:
	@echo "Installing pymongo if needed ..."
	pip install -q pymongo
	python scripts/seed_mongodb.py

# ─── Connectors ───────────────────────────────────────────────────────────────
connector:
	chmod +x scripts/register_connector.sh
	./scripts/register_connector.sh

# ─── Observability ────────────────────────────────────────────────────────────
status:
	docker compose ps

logs:
	docker compose logs -f

logs-kafka:
	docker compose logs -f kafka-connect

# ─── Verification helpers ─────────────────────────────────────────────────────
# Consume the transactions topic (Ctrl+C to stop)
consume-transactions:
	docker exec -it kafka kafka-console-consumer \
		--bootstrap-server kafka:9092 \
		--topic fraud.fraud_detection.transactions \
		--from-beginning

# Consume the heartbeat topic (Ctrl+C to stop)
consume-heartbeat:
	docker exec -it kafka kafka-console-consumer \
		--bootstrap-server kafka:9092 \
		--topic debezium-heartbeat.fraud \
		--from-beginning
