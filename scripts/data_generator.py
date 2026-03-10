"""
scripts/data_generator.py

Generates realistic fake banking transactions and publishes them
to a local Kafka topic — completely free using Docker + faker.

Simulates:
  - 1 to 2 million records/day  →  ~700 to 1,100 records every 2 minutes
  - Nested JSON with an 'offers' array (mirrors the real bank feed)
  - ~30% of transactions qualify for at least one merchant offer

Install dependencies:
    pip install kafka-python faker

Run:
    # Normal pace (~14 records/sec = ~1,700/2 min)
    python scripts/data_generator.py

    # Fast mode — flood the topic quickly for testing
    python scripts/data_generator.py --mode fast

    # Slow mode — one message every 2 seconds for step-by-step debugging
    python scripts/data_generator.py --mode slow

    # Produce exactly N records then stop
    python scripts/data_generator.py --count 5000
"""

import json
import time
import random
import argparse
import logging
from datetime import datetime, timezone
from uuid import uuid4

from faker import Faker
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

fake = Faker("en_IN")   # Indian locale — realistic names, phone numbers

# ─────────────────────────────────────────────
# Reference data — mirrors S3 lookup files
# ─────────────────────────────────────────────

MERCHANT_OFFERS = {
    "MCC_5411": {   # Supermarkets
        "merchant_name": "FreshMart",
        "offers": [
            {"offer_id": "OFF_001", "offer_type": "CASHBACK",  "offer_description": "10% cashback on groceries",  "discount_percentage": 10, "valid_until": "2025-12-31"},
            {"offer_id": "OFF_002", "offer_type": "DISCOUNT",  "offer_description": "Flat ₹100 off above ₹500",  "discount_percentage": 5,  "valid_until": "2025-12-31"},
        ]
    },
    "MCC_5812": {   # Restaurants
        "merchant_name": "Swiggy",
        "offers": [
            {"offer_id": "OFF_003", "offer_type": "DISCOUNT",  "offer_description": "20% off on food orders",    "discount_percentage": 20, "valid_until": "2025-11-30"},
        ]
    },
    "MCC_5541": {   # Petrol stations
        "merchant_name": "Indian Oil",
        "offers": [
            {"offer_id": "OFF_004", "offer_type": "CASHBACK",  "offer_description": "1% cashback on fuel",       "discount_percentage": 1,  "valid_until": "2025-12-31"},
        ]
    },
    "MCC_5912": {   # Pharmacies
        "merchant_name": "Apollo Pharmacy",
        "offers": [
            {"offer_id": "OFF_005", "offer_type": "DISCOUNT",  "offer_description": "15% off on medicines",      "discount_percentage": 15, "valid_until": "2025-10-31"},
        ]
    },
    "MCC_5999": {   # General retail — no active offers
        "merchant_name": "General Store",
        "offers": []
    },
    "MCC_4111": {   # Transport
        "merchant_name": "Ola",
        "offers": [
            {"offer_id": "OFF_006", "offer_type": "CASHBACK",  "offer_description": "5% cashback on rides",      "discount_percentage": 5,  "valid_until": "2025-12-31"},
        ]
    },
    "MCC_5045": {   # Electronics
        "merchant_name": "Croma",
        "offers": [
            {"offer_id": "OFF_007", "offer_type": "EMI",       "offer_description": "No-cost EMI on electronics","discount_percentage": 0,  "valid_until": "2025-09-30"},
        ]
    },
}

CHANNELS   = ["POS", "ONLINE", "ATM", "MOBILE_BANKING", "UPI"]
CURRENCIES = ["INR"]
SEGMENTS   = ["PREMIUM", "STANDARD", "BASIC"]

# Fixed pool of 500 fake customer account IDs (stable across runs)
random.seed(42)
ACCOUNT_POOL = [f"ACC{str(i).zfill(6)}" for i in random.sample(range(100000, 999999), 500)]
random.seed()   # reset to true random


# ─────────────────────────────────────────────
# Message builder
# ─────────────────────────────────────────────

def build_transaction() -> dict:
    """
    Build one realistic fake transaction message in nested JSON format.
    ~30% of transactions get offer entries in the 'offers' array.
    """
    merchant_code = random.choice(list(MERCHANT_OFFERS.keys()))
    merchant_data = MERCHANT_OFFERS[merchant_code]
    account_id    = random.choice(ACCOUNT_POOL)

    # 30% chance the transaction qualifies for an offer
    has_offer  = random.random() < 0.30 and len(merchant_data["offers"]) > 0
    offers     = random.sample(merchant_data["offers"], 1) if has_offer else []

    now = datetime.now(timezone.utc)

    return {
        "transaction_id":   str(uuid4()),
        "account_id":       account_id,
        "transaction_date": now.strftime("%Y-%m-%d"),
        "transaction_time": now.strftime("%H:%M:%S"),
        "amount":           round(random.uniform(50, 15000), 2),
        "currency":         "INR",
        "merchant_code":    merchant_code,
        "merchant_name":    merchant_data["merchant_name"],
        "channel":          random.choice(CHANNELS),
        "offers":           offers,    # nested array — flattened by PySpark explode()
    }


# ─────────────────────────────────────────────
# Kafka producer
# ─────────────────────────────────────────────

def create_producer(bootstrap_servers: str = "localhost:9092") -> KafkaProducer:
    """Connect to local Kafka with retry logic."""
    for attempt in range(1, 11):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
                acks="all",                 # wait for broker acknowledgement
                retries=3,
                linger_ms=50,              # micro-batch sends for throughput
                batch_size=16384,
            )
            logger.info(f"✅ Connected to Kafka at {bootstrap_servers}")
            return producer
        except NoBrokersAvailable:
            logger.warning(f"Kafka not ready — attempt {attempt}/10. Retrying in 5s …")
            time.sleep(5)
    raise RuntimeError("❌ Could not connect to Kafka after 10 attempts. Is Docker running?")


def on_send_error(exc):
    logger.error(f"Failed to send message: {exc}")


# ─────────────────────────────────────────────
# Main producer loop
# ─────────────────────────────────────────────

def run(mode: str = "normal", count: int = None,
        topic: str = "bank.transactions.raw",
        bootstrap_servers: str = "localhost:9092"):

    # Delay between messages (seconds)
    delays = {
        "slow":   2.0,    # 1 msg / 2s  — great for watching messages one by one
        "normal": 0.07,   # ~14 msg/s   → ~1,700 per 2 min  (within 700-1,100 peak range)
        "fast":   0.0,    # no delay    — flood mode for load testing
    }
    delay = delays.get(mode, 0.07)

    producer  = create_producer(bootstrap_servers)
    sent      = 0
    report_every = 100

    logger.info(f"🚀 Starting producer | topic={topic} | mode={mode} | count={'∞' if count is None else count}")
    logger.info(f"   Open http://localhost:8080 to watch messages in Kafka UI")

    try:
        while True:
            if count is not None and sent >= count:
                logger.info(f"✅ Reached target of {count} messages. Done.")
                break

            txn = build_transaction()

            producer.send(
                topic,
                key=txn["account_id"],     # partition by account for ordering
                value=txn,
            ).add_errback(on_send_error)

            sent += 1

            if sent % report_every == 0:
                has_offer = "✓ offer" if txn["offers"] else "  no offer"
                logger.info(
                    f"  [{sent:>7,} sent]  "
                    f"account={txn['account_id']}  "
                    f"merchant={txn['merchant_name']:<20}  "
                    f"amount=₹{txn['amount']:>8.2f}  "
                    f"{has_offer}"
                )

            if delay > 0:
                time.sleep(delay)

    except KeyboardInterrupt:
        logger.info(f"\n⏹  Stopped by user. Total sent: {sent:,}")
    finally:
        producer.flush()
        producer.close()
        logger.info("Producer closed.")


# ─────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Banking transaction data generator")
    parser.add_argument("--mode",    choices=["slow", "normal", "fast"], default="normal",
                        help="slow=1/2s | normal=~14/s | fast=no delay")
    parser.add_argument("--count",   type=int, default=None,
                        help="Stop after N messages (default: run forever)")
    parser.add_argument("--topic",   default="bank.transactions.raw",
                        help="Kafka topic name")
    parser.add_argument("--servers", default="localhost:9092",
                        help="Kafka bootstrap servers")
    args = parser.parse_args()

    run(mode=args.mode, count=args.count, topic=args.topic, bootstrap_servers=args.servers)