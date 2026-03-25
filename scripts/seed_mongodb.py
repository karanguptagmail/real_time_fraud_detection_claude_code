#!/usr/bin/env python3
"""
Seed MongoDB with sample transactions for fraud detection testing.

What this creates:
  - 80  normal transactions (randomised users, amounts, locations)
  - 6   velocity fraud transactions (same user, triggers Rule 1 in Epic 2)
  - 11  amount anomaly transactions (10 normal + 1 spike, triggers Rule 2 in Epic 2)
  - 1   known-fraud device transaction (triggers Rule 3 / Blacklist Match in Epic 2)

Usage:
  python scripts/seed_mongodb.py
  python scripts/seed_mongodb.py --host localhost --port 27017
"""

import argparse
import random
import uuid
from datetime import datetime, timezone

try:
    from pymongo import MongoClient
    from pymongo.errors import ConnectionFailure
except ImportError:
    print("pymongo not installed. Run: pip install pymongo")
    raise SystemExit(1)


# ─── Known fraud identifiers (used by blacklist seed in Epic 2) ───────────────
FRAUD_DEVICE_IDS = ["device_fraud_001", "device_fraud_002", "device_fraud_003"]
FRAUD_IP_ADDRESSES = ["10.0.0.99", "172.16.100.1"]
FRAUD_ACCOUNT_IDS = ["user_fraud_blacklisted"]

MERCHANTS = ["Amazon", "Walmart", "Starbucks", "Apple", "Netflix", "Uber", "Airbnb"]
CURRENCIES = ["USD", "EUR", "GBP", "CAD", "AUD"]
CHANNELS = ["web", "mobile", "pos"]
COUNTRIES = ["US", "GB", "DE", "FR", "CA", "AU", "JP"]


def now():
    return datetime.now(timezone.utc)


def random_location(country=None):
    """Generate a realistic lat/lng for a given country (approximate bounding boxes)."""
    bounds = {
        "US": {"lat": (25.0, 49.0), "lng": (-125.0, -67.0)},
        "GB": {"lat": (50.0, 58.0), "lng": (-5.0, 2.0)},
        "DE": {"lat": (47.0, 55.0), "lng": (6.0, 15.0)},
        "FR": {"lat": (42.0, 51.0), "lng": (-5.0, 8.0)},
        "CA": {"lat": (43.0, 60.0), "lng": (-140.0, -52.0)},
    }
    country = country or random.choice(list(bounds.keys()))
    b = bounds.get(country, bounds["US"])
    return {
        "lat": round(random.uniform(*b["lat"]), 4),
        "lng": round(random.uniform(*b["lng"]), 4),
        "country": country,
    }


def make_transaction(user_id=None, **overrides):
    """Build a single transaction document matching the generic schema."""
    country = random.choice(COUNTRIES)
    doc = {
        "transaction_id": str(uuid.uuid4()),
        "user_id": user_id or f"user_{random.randint(1, 50):03d}",
        "amount": round(random.uniform(5.0, 300.0), 2),
        "currency": random.choice(CURRENCIES),
        "merchant": random.choice(MERCHANTS),
        "device_id": f"device_{random.randint(1, 200):03d}",
        "ip_address": f"192.168.{random.randint(1, 254)}.{random.randint(1, 254)}",
        "location": random_location(country if country in ("US", "GB", "DE", "FR", "CA") else "US"),
        "channel": random.choice(CHANNELS),
        "status": "pending",
        "created_at": now(),
        "metadata": {},
    }
    doc.update(overrides)
    return doc


def seed(db):
    col = db.transactions
    col.drop()
    docs = []

    # ── 80 normal transactions ─────────────────────────────────────────────────
    for _ in range(80):
        docs.append(make_transaction())

    # ── Fraud Pattern 1: Velocity (Rule 1) ────────────────────────────────────
    # Same user submits 6 transactions — exceeds the 5-in-60s threshold.
    velocity_user = "user_velocity_test"
    for _ in range(6):
        docs.append(make_transaction(user_id=velocity_user, amount=round(random.uniform(10, 50), 2)))

    # ── Fraud Pattern 2: Amount Anomaly (Rule 2) ──────────────────────────────
    # 10 normal transactions establish a ~$50 average, then one $750 spike.
    anomaly_user = "user_amount_anomaly_test"
    for _ in range(10):
        docs.append(make_transaction(user_id=anomaly_user, amount=round(random.uniform(30.0, 70.0), 2)))
    docs.append(make_transaction(user_id=anomaly_user, amount=750.00))

    # ── Fraud Pattern 3: Blacklist Match (Rule 3) ─────────────────────────────
    # Known-fraud device — will be in the blacklist Kafka topic in Epic 2.
    docs.append(make_transaction(device_id=FRAUD_DEVICE_IDS[0]))

    col.insert_many(docs)

    print("✓ Seeded MongoDB fraud_detection.transactions")
    print(f"  Total documents  : {len(docs)}")
    print(f"  Normal           : 80")
    print(f"  Velocity fraud   : 6  (user: {velocity_user})")
    print(f"  Amount anomaly   : 11 (user: {anomaly_user}, last tx = $750.00)")
    print(f"  Blacklist device : 1  (device: {FRAUD_DEVICE_IDS[0]})")
    print()
    print("Verify with:")
    print("  mongosh mongodb://localhost:27017/fraud_detection --eval 'db.transactions.countDocuments()'")
    print("  mongosh mongodb://localhost:27017/fraud_detection --eval 'db.transactions.findOne()'")


def main():
    parser = argparse.ArgumentParser(description="Seed MongoDB with sample fraud detection transactions")
    parser.add_argument("--host", default="localhost", help="MongoDB host (default: localhost)")
    parser.add_argument("--port", default=27017, type=int, help="MongoDB port (default: 27017)")
    args = parser.parse_args()

    uri = f"mongodb://{args.host}:{args.port}/?replicaSet=rs0"
    print(f"Connecting to {uri} ...")

    try:
        client = MongoClient(uri, serverSelectionTimeoutMS=5000)
        client.admin.command("ping")
    except ConnectionFailure as e:
        print(f"✗ Could not connect to MongoDB: {e}")
        print("  Is docker compose up -d running?")
        raise SystemExit(1)

    seed(client.fraud_detection)
    client.close()


if __name__ == "__main__":
    main()
