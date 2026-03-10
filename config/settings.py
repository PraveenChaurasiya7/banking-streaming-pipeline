"""
config/settings.py

Centralised configuration for all pipeline components.
All values are read from environment variables so the same codebase
runs in dev / staging / prod without any code changes.

On EMR, inject via:
    --conf spark.yarn.appMasterEnv.KAFKA_BOOTSTRAP_SERVERS=broker1:9092
or via the EMR bootstrap action / Step environment block.
"""

import os


class AppConfig:

    # ── Kafka ─────────────────────────────────────────────────────────────────
    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "broker1:9092,broker2:9092")
    KAFKA_TOPIC             = os.getenv("KAFKA_TOPIC",             "bank.transactions.raw")
    KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    KAFKA_SASL_MECHANISM    = os.getenv("KAFKA_SASL_MECHANISM",    "SCRAM-SHA-256")
    KAFKA_SASL_JAAS_CONFIG  = os.getenv("KAFKA_SASL_JAAS_CONFIG",  "")  # injected at runtime

    # Peak load: ~1,100 records / 2 min — cap offsets per trigger to prevent memory spikes
    MAX_OFFSETS_PER_TRIGGER = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "1200"))

    # ── Spark Streaming ───────────────────────────────────────────────────────
    TRIGGER_INTERVAL    = os.getenv("TRIGGER_INTERVAL",    "2 minutes")
    CHECKPOINT_LOCATION = os.getenv("CHECKPOINT_LOCATION", "s3://banking-pipeline-checkpoints/spark/")

    # ── S3 Paths ──────────────────────────────────────────────────────────────
    S3_OUTPUT_PATH             = os.getenv("S3_OUTPUT_PATH",             "s3://banking-pipeline-data/enriched-transactions/")
    S3_CUSTOMER_REFERENCE_PATH = os.getenv("S3_CUSTOMER_REFERENCE_PATH", "s3://banking-pipeline-reference/customers/")
    S3_OFFER_REFERENCE_PATH    = os.getenv("S3_OFFER_REFERENCE_PATH",    "s3://banking-pipeline-reference/offers/")

    # ── Oracle (on-premise via JDBC) ──────────────────────────────────────────
    ORACLE_JDBC_URL  = os.getenv("ORACLE_JDBC_URL",  "jdbc:oracle:thin:@//db-host:1521/BANKDW")
    ORACLE_TABLE     = os.getenv("ORACLE_TABLE",     "BANK_DW.ENRICHED_TRANSACTIONS")
    ORACLE_USER      = os.getenv("ORACLE_USER",      "")
    ORACLE_PASSWORD  = os.getenv("ORACLE_PASSWORD",  "")

    # ── Gupchup SMS API ───────────────────────────────────────────────────────
    GUPCHUP_API_URL  = os.getenv("GUPCHUP_API_URL",  "https://enterprise.smsgupshup.com/GatewayAPI/rest")
    GUPCHUP_USER_ID  = os.getenv("GUPCHUP_USER_ID",  "")
    GUPCHUP_PASSWORD = os.getenv("GUPCHUP_PASSWORD", "")

    # ── Monitoring ────────────────────────────────────────────────────────────
    LAMBDA_FUNCTION_NAME = os.getenv("LAMBDA_FUNCTION_NAME", "banking-pipeline-email-notifier")
    ATHENA_DATABASE      = os.getenv("ATHENA_DATABASE",      "banking_pipeline_db")
    ATHENA_OUTPUT_S3     = os.getenv("ATHENA_OUTPUT_S3",     "s3://banking-pipeline-data/athena-results/")
    AWS_REGION           = os.getenv("AWS_REGION",           "ap-south-1")