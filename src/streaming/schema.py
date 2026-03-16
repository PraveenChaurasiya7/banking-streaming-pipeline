"""
src/streaming/schema.py

Defines the schema (structure) of the raw transaction JSON
messages coming from the Kafka topic.

Why do we define schema manually?
- PySpark can infer schema automatically but it's slow —
  it reads all data first to guess types.
- For streaming, we always define schema upfront so Spark
  knows exactly what to expect without any guessing.

Sample Kafka message this schema maps to:
{
    "transaction_id":   "a1b2c3d4-...",
    "account_id":       "ACC123456",
    "transaction_date": "2024-06-01",
    "transaction_time": "14:32:11",
    "amount":           1250.75,
    "currency":         "INR",
    "merchant_code":    "MCC_5812",
    "merchant_name":    "Swiggy",
    "channel":          "ONLINE",
    "offers": [
        {
            "offer_id":           "OFF_003",
            "offer_type":         "DISCOUNT",
            "offer_description":  "20% off on food orders",
            "discount_percentage": 20,
            "valid_until":        "2025-11-30"
        }
    ]
}
"""

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    ArrayType,
    LongType,
)

# ── Schema for each individual offer inside the 'offers' array ──────────────
# This is the nested part — one transaction can have multiple offers.
OFFER_SCHEMA = StructType([
    StructField("offer_id",            StringType(), True),
    StructField("offer_type",          StringType(), True),
    StructField("offer_description",   StringType(), True),
    StructField("discount_percentage", DoubleType(), True),
    StructField("valid_until",         StringType(), True),
])

# ── Schema for the full transaction message ──────────────────────────────────
# 'offers' is an ArrayType — meaning it's a list of OFFER_SCHEMA objects.
# explode() in kafka_consumer.py will flatten this list into individual rows.
TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id",   StringType(), True),
    StructField("account_id",       StringType(), True),
    StructField("transaction_date", StringType(), True),
    StructField("transaction_time", StringType(), True),
    StructField("amount",           DoubleType(), True),
    StructField("currency",         StringType(), True),
    StructField("merchant_code",    StringType(), True),
    StructField("merchant_name",    StringType(), True),
    StructField("channel",          StringType(), True),
    StructField("offers",           ArrayType(OFFER_SCHEMA), True),
])