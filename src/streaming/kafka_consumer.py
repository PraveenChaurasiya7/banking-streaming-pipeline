"""
src/streaming/kafka_consumer.py

Step 3 — PySpark Structured Streaming Job.

What this file does:
  1. Creates a SparkSession (the entry point for all PySpark work)
  2. Connects to local Kafka and reads the transaction topic
  3. Deserialises raw bytes → JSON using our schema
  4. Flattens the nested 'offers' array using explode()
  5. Adds helper columns (row_id, processed_at)
  6. Prints parsed results to console every 2 minutes (for now)
     — in later steps we'll replace the console with real outputs

Run from project root (with venv active):
    python src/streaming/kafka_consumer.py

Stop with Ctrl+C
"""

import os
import sys
import logging

# ── Make sure Python can find our src/ and config/ folders ──────────────────
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from src.streaming.schema import TRANSACTION_SCHEMA
from src.enrichment.data_enricher import DataEnricher
from config.settings import AppConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# 1. Create Spark Session
# ─────────────────────────────────────────────────────────────────────────────

def create_spark_session() -> SparkSession:
    """
    Create and configure SparkSession for local development.

    Key settings explained:
    - master("local[*]")    → run on your laptop using all CPU cores
                               (on EMR this changes to "yarn")
    - kafka jar package     → downloads the Kafka connector for Spark
                               automatically from Maven on first run
    - shuffle.partitions=4  → default is 200 which is too many for
                               local dev with small data volumes
    """
    return (
        SparkSession.builder
        .appName("BankingStreamingPipeline")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.2,"
            "org.slf4j:slf4j-api:1.7.32"
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.showConsoleProgress", "false")  # cleaner logs
        # Suppress verbose Spark INFO logs — show only our logs
        .config("spark.driver.extraJavaOptions", "-Dlog4j.logLevel=WARN")
        .getOrCreate()
    )


# ─────────────────────────────────────────────────────────────────────────────
# 2. Read from Kafka
# ─────────────────────────────────────────────────────────────────────────────

def read_kafka_stream(spark: SparkSession, config: AppConfig):
    """
    Connect to Kafka and return a raw streaming DataFrame.

    What Kafka gives us:
    Each row has these columns automatically:
      - key       (bytes) → account_id in our case
      - value     (bytes) → the JSON transaction message
      - topic     (string)
      - partition (int)
      - offset    (long)  → position in the topic
      - timestamp (timestamp)

    We only care about 'value' (the message) and 'offset' + 'timestamp'
    for tracking purposes.

    startingOffsets="latest" → only process NEW messages from now on.
    Change to "earliest" if you want to reprocess all messages from start.
    """
    logger.info(f"Connecting to Kafka at {config.KAFKA_BOOTSTRAP_SERVERS} ...")
    logger.info(f"Subscribing to topic: {config.KAFKA_TOPIC}")

    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe",               config.KAFKA_TOPIC)
        .option("startingOffsets",         "latest")
        .option("maxOffsetsPerTrigger",    config.MAX_OFFSETS_PER_TRIGGER)
        .option("failOnDataLoss",          "false") # Added to continue with available offset (it changes with every rerun of Docker)
        .load()
    )


# ─────────────────────────────────────────────────────────────────────────────
# 3. Parse & Flatten Transactions
# ─────────────────────────────────────────────────────────────────────────────

def parse_transactions(raw_df):
    """
    Transform raw Kafka bytes into a clean, flat DataFrame.

    Step by step:
    a) Cast 'value' column from bytes → string (raw JSON text)
    b) from_json() → parse JSON string into structured columns
       using our TRANSACTION_SCHEMA
    c) Select all fields from the parsed struct
    d) explode() → flatten the nested 'offers' array
       Before: 1 row with offers=[offer1, offer2]
       After:  2 rows, one per offer
    e) Add row_id and processed_at for tracking

    explode_outer() vs explode():
    - explode()       → drops rows where offers array is empty/null
    - explode_outer() → keeps rows even with no offers (they get null)
    We use explode_outer() so we keep ALL transactions, not just ones
    with offers — important for complete analytics.
    """

    # ── a & b: bytes → JSON string → structured columns ─────────────────────
    parsed = (
        raw_df
        .select(
            # Kafka metadata we want to keep
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            # Parse the JSON value using our schema
            F.from_json(
                F.col("value").cast("string"),
                TRANSACTION_SCHEMA
            ).alias("data")
        )
        # Expand data.* into individual columns
        .select("kafka_offset", "kafka_timestamp", "data.*")
    )

    # ── c: explode nested offers array into individual rows ──────────────────
    exploded = (
        parsed
        # explode_outer keeps rows with no offers (offers will be null)
        .withColumn("offer", F.explode_outer(F.col("offers")))
        # Drop the original array — we now have one row per offer
        .drop("offers")
        # Pull individual offer fields up to top level columns
        .withColumn("offer_id",            F.col("offer.offer_id"))
        .withColumn("offer_type",          F.col("offer.offer_type"))
        .withColumn("offer_description",   F.col("offer.offer_description"))
        .withColumn("discount_percentage", F.col("offer.discount_percentage"))
        .withColumn("valid_until",         F.col("offer.valid_until"))
        # Drop the intermediate offer struct
        .drop("offer")
    )

    # ── d: add tracking columns ──────────────────────────────────────────────
    final = (
        exploded
        # monotonically_increasing_id → unique ID per row within this job run
        # Used later for dedup anti-join when writing to Oracle/SQLite
        # .withColumn("row_id",       F.monotonically_increasing_id()) -- Commented for error while running
        # When this row was processed by Spark
        # .withColumn("processed_at", F.current_timestamp()) -- Commented for error while running
    )

    return final


# ─────────────────────────────────────────────────────────────────────────────
# 4. Process each micro-batch
# ─────────────────────────────────────────────────────────────────────────────

def process_batch(batch_df, batch_id: int, enricher: DataEnricher):
    """
    Called automatically by Spark every 2 minutes.
    Now enriches each batch before logging.
    """
    # Add row_id and processed_at (safe here inside foreachBatch)
    batch_df = (
        batch_df
        .withColumn("row_id",       F.monotonically_increasing_id())
        .withColumn("processed_at", F.current_timestamp())
    )

    count = batch_df.count()

    if count == 0:
        logger.info(f"[Batch {batch_id}] Empty batch — waiting for messages ...")
        return

    # ── Enrich ───────────────────────────────────────────────────────────────
    enriched_df = enricher.enrich(batch_df)

    # ── Summary counts ────────────────────────────────────────────────────────
    total         = enriched_df.count()
    with_offer    = enriched_df.filter(F.col("offer_id").isNotNull()).count()
    sms_eligible  = enriched_df.filter(F.col("sms_message").isNotNull()).count()
    without_offer = total - with_offer

    logger.info(f"[Batch {batch_id}] ── Batch Summary ──────────────────")
    logger.info(f"[Batch {batch_id}]   Total rows      : {total:,}")
    logger.info(f"[Batch {batch_id}]   With offer      : {with_offer:,}")
    logger.info(f"[Batch {batch_id}]   Without offer   : {without_offer:,}")
    logger.info(f"[Batch {batch_id}]   SMS eligible    : {sms_eligible:,}")
    logger.info(f"[Batch {batch_id}] ───────────────────────────────────")

    # ── Show enriched sample ──────────────────────────────────────────────────
    logger.info(f"[Batch {batch_id}] Sample enriched rows:")
    enriched_df.select(
        "account_id",
        "customer_name",
        "customer_phone",
        "merchant_name",
        "offer_description",
        "sms_message",
    ).show(5, truncate=60)

def old_process_batch(batch_df, batch_id: int):
    """
    Called automatically by Spark every 2 minutes with the latest batch.

    Right now we just:
    - Count total rows
    - Count how many have offers
    - Show a sample of parsed data

    In later steps this function will call:
    - DataEnricher (Step 4)
    - SMSSender    (Step 5)
    - OracleWriter (Step 6)
    - S3Writer     (Step 6)
    """

    # Add row_id here — safe because foreachBatch runs on a static DataFrame
    batch_df = batch_df \
        .withColumn("row_id",       F.monotonically_increasing_id()) \
        .withColumn("processed_at", F.current_timestamp())
    

    count = batch_df.count()

    if count == 0:
        logger.info(f"[Batch {batch_id}] Empty batch — waiting for messages ...")
        return

    # Count rows with and without offers
    with_offer    = batch_df.filter(F.col("offer_id").isNotNull()).count()
    without_offer = count - with_offer

    logger.info(f"[Batch {batch_id}] ── Batch Summary ──────────────────")
    logger.info(f"[Batch {batch_id}]   Total rows      : {count:,}")
    logger.info(f"[Batch {batch_id}]   With offer      : {with_offer:,}")
    logger.info(f"[Batch {batch_id}]   Without offer   : {without_offer:,}")
    logger.info(f"[Batch {batch_id}] ───────────────────────────────────")

    # Show a few sample rows so we can verify parsing is correct
    logger.info(f"[Batch {batch_id}] Sample parsed rows:")
    batch_df.select(
        "transaction_id",
        "account_id",
        "amount",
        "merchant_name",
        "offer_id",
        "offer_description",
        "processed_at"
    ).show(5, truncate=False)


# ─────────────────────────────────────────────────────────────────────────────
# 5. Main — wire everything together
# ─────────────────────────────────────────────────────────────────────────────

def main():
    config = AppConfig()
    spark  = create_spark_session()

    # Suppress noisy Spark logs — only show warnings and errors
    spark.sparkContext.setLogLevel("WARN")

    # Create enricher once — loads and caches reference data at startup
    enricher = DataEnricher(spark)

    logger.info("=" * 55)
    logger.info("  Banking Streaming Pipeline — Step 3")
    logger.info("  PySpark Structured Streaming")
    logger.info("=" * 55)

    # Read raw stream from Kafka
    raw_stream = read_kafka_stream(spark, config)
    parsed_stream = parse_transactions(raw_stream)

    query = (
        parsed_stream
        .writeStream
        .outputMode("append")
        # Pass enricher via lambda so it's available inside process_batch
        .foreachBatch(lambda df, bid: process_batch(df, bid, enricher))
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .option("checkpointLocation", "./checkpoints/streaming")
        .start()
    )

    logger.info(f"Streaming query started!")
    logger.info(f"Trigger interval : {config.TRIGGER_INTERVAL}")
    logger.info(f"Kafka topic      : {config.KAFKA_TOPIC}")
    logger.info(f"Waiting for messages ... (Ctrl+C to stop)")

    query.awaitTermination()

    """
    # Parse and flatten the JSON
    parsed_stream = parse_transactions(raw_stream)

    # Start streaming — trigger every 2 minutes
    # foreachBatch → calls process_batch() with each micro-batch DataFrame
    query = (
        parsed_stream
        .writeStream
        .outputMode("append")
        .foreachBatch(process_batch)
        .trigger(processingTime=config.TRIGGER_INTERVAL)
        .option("checkpointLocation", "./checkpoints/streaming")
        .start()
    )

    logger.info(f"Streaming query started!")
    logger.info(f"Trigger interval : {config.TRIGGER_INTERVAL}")
    logger.info(f"Kafka topic      : {config.KAFKA_TOPIC}")
    logger.info(f"Waiting for messages ... (Ctrl+C to stop)")

    query.awaitTermination()
    """
    


if __name__ == "__main__":
    main()