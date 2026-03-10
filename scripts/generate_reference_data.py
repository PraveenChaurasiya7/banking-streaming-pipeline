"""
scripts/generate_reference_data.py

Generates two static reference files that the PySpark enrichment job
joins against at runtime — mimicking what would be stored in S3.

Outputs (saved to data/reference/):
    customers.parquet   — 500 customer records (account_id, name, phone, segment …)
    offers.parquet      — offer metadata matching MERCHANT_OFFERS in data_generator.py

Run once before starting the pipeline:
    pip install faker pandas pyarrow
    python scripts/generate_reference_data.py
"""

import random
import pandas as pd
from pathlib import Path
from faker import Faker

fake = Faker("en_IN")
random.seed(42)

OUTPUT_DIR = Path(__file__).parent.parent / "data" / "reference"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# ─────────────────────────────────────────────
# 1. Customer reference
# ─────────────────────────────────────────────

ACCOUNT_POOL = [f"ACC{str(i).zfill(6)}" for i in random.sample(range(100000, 999999), 500)]
SEGMENTS     = ["PREMIUM", "STANDARD", "BASIC"]
LANGUAGES    = ["English", "Hindi", "Tamil", "Telugu", "Marathi"]

customers = []
for account_id in ACCOUNT_POOL:
    customers.append({
        "account_id":         account_id,
        "customer_name":      fake.name(),
        "phone_number":       f"+91{fake.numerify('##########')}",
        "email":              fake.email(),
        "segment":            random.choices(SEGMENTS, weights=[20, 50, 30])[0],
        "preferred_language": random.choice(LANGUAGES),
        "city":               fake.city(),
        "date_of_birth":      fake.date_of_birth(minimum_age=21, maximum_age=65).isoformat(),
    })

customers_df = pd.DataFrame(customers)
customers_df.to_parquet(OUTPUT_DIR / "customers.parquet", index=False)
print(f"✅ customers.parquet — {len(customers_df):,} rows → {OUTPUT_DIR / 'customers.parquet'}")
print(customers_df.head(3).to_string(index=False))


# ─────────────────────────────────────────────
# 2. Offer reference
# ─────────────────────────────────────────────

offers_raw = [
    {"offer_id": "OFF_001", "merchant_code": "MCC_5411", "merchant_name": "FreshMart",       "offer_description": "10% cashback on groceries",   "offer_status": "ACTIVE",  "discount_percentage": 10, "valid_until": "2025-12-31"},
    {"offer_id": "OFF_002", "merchant_code": "MCC_5411", "merchant_name": "FreshMart",       "offer_description": "Flat ₹100 off above ₹500",    "offer_status": "ACTIVE",  "discount_percentage": 5,  "valid_until": "2025-12-31"},
    {"offer_id": "OFF_003", "merchant_code": "MCC_5812", "merchant_name": "Swiggy",          "offer_description": "20% off on food orders",       "offer_status": "ACTIVE",  "discount_percentage": 20, "valid_until": "2025-11-30"},
    {"offer_id": "OFF_004", "merchant_code": "MCC_5541", "merchant_name": "Indian Oil",      "offer_description": "1% cashback on fuel",          "offer_status": "ACTIVE",  "discount_percentage": 1,  "valid_until": "2025-12-31"},
    {"offer_id": "OFF_005", "merchant_code": "MCC_5912", "merchant_name": "Apollo Pharmacy", "offer_description": "15% off on medicines",         "offer_status": "EXPIRED", "discount_percentage": 15, "valid_until": "2024-10-31"},
    {"offer_id": "OFF_006", "merchant_code": "MCC_4111", "merchant_name": "Ola",             "offer_description": "5% cashback on rides",         "offer_status": "ACTIVE",  "discount_percentage": 5,  "valid_until": "2025-12-31"},
    {"offer_id": "OFF_007", "merchant_code": "MCC_5045", "merchant_name": "Croma",           "offer_description": "No-cost EMI on electronics",   "offer_status": "ACTIVE",  "discount_percentage": 0,  "valid_until": "2025-09-30"},
]

offers_df = pd.DataFrame(offers_raw)
offers_df.to_parquet(OUTPUT_DIR / "offers.parquet", index=False)
print(f"\n✅ offers.parquet — {len(offers_df):,} rows → {OUTPUT_DIR / 'offers.parquet'}")
print(offers_df.to_string(index=False))

print("\n🎉 Reference data ready. In production these files live in S3.")
print("   For local testing, update config/settings.py S3 paths to point to ./data/reference/")