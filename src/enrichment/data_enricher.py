"""
src/enrichment/data_enricher.py

Step 4 — Data Enrichment.

What this file does:
  1. Loads customer and offer reference Parquet files ONCE at startup
  2. Caches them in Spark memory so every micro-batch reuses them
     without re-reading from disk
  3. Joins each micro-batch transaction DataFrame with both
     reference datasets to add full customer and offer details
  4. Builds the SMS message text column for eligible transactions

Key design decisions:
  - broadcast join  → sends small reference tables to every Spark
                       executor so the join happens locally without
                       shuffling the large transaction data across
                       the network
  - cache()         → pins reference DataFrames in memory after the
                       first read so subsequent micro-batches reuse
                       the in-memory copy instead of re-reading disk
  - left join       → keeps ALL transactions even if no customer or
                       offer match is found (important for audit)
  - explode_outer() was used in Step 3 so transactions without offers
    already have null offer_id — we handle those gracefully here

Run from project root (with venv active):
    Called automatically by kafka_consumer.py — not run directly
"""

import os
import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)

# Path to local reference Parquet files
# In production (AWS) these would be S3 paths like:
#   s3://banking-pipeline-reference/customers/
# For local dev we point to the data/reference/ folder
BASE_DIR = os.path.join(os.path.dirname(__file__), "../../data/reference")
CUSTOMER_PATH = os.path.join(BASE_DIR, "customers.parquet")
OFFER_PATH    = os.path.join(BASE_DIR, "offers.parquet")


class DataEnricher:
    """
    Loads reference data once, caches it, and enriches each
    micro-batch via broadcast joins.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark
        self._customer_df = None
        self._offer_df    = None
        # Load and cache reference data immediately on startup
        self._load_reference_data()

    # ─────────────────────────────────────────────
    # Reference data loading
    # ─────────────────────────────────────────────

    def _load_reference_data(self):
        """
        Read both Parquet files from disk and cache them in memory.

        Why cache()?
        ------------
        Without cache(), every micro-batch trigger (every 2 minutes)
        would re-read the Parquet files from disk. With cache(), the
        first read loads them into Spark's distributed memory and all
        subsequent batches reuse the in-memory copy instantly.

        Why select only needed columns?
        --------------------------------
        We only keep the columns we actually use in the join and SMS.
        This reduces memory usage and makes the join faster.
        """
        logger.info("Loading reference data ...")

        # ── Customer reference ───────────────────────────────────────────────
        self._customer_df = (
            self.spark.read
            .parquet(CUSTOMER_PATH)
            .select(
                F.col("account_id"),
                F.col("customer_name"),
                F.col("phone_number").alias("customer_phone"),
                F.col("email").alias("customer_email"),
                F.col("segment"),
                F.col("preferred_language"),
            )
            .cache()    # pin in memory — avoids re-reading every batch
        )

        # ── Offer reference ──────────────────────────────────────────────────
        self._offer_df = (
            self.spark.read
            .parquet(OFFER_PATH)
            .select(
                F.col("offer_id"),
                F.col("merchant_code"),
                F.col("offer_description").alias("offer_description"),
                F.col("offer_status"),
                F.col("discount_percentage"),
                F.col("valid_until").alias("offer_valid_until"),
            )
            .cache()
        )

        # Trigger materialisation now so the first batch is not
        # delayed by a slow disk read
        customer_count = self._customer_df.count()
        offer_count    = self._offer_df.count()

        logger.info(f"Reference data loaded and cached:")
        logger.info(f"  Customers : {customer_count:,}")
        logger.info(f"  Offers    : {offer_count:,}")

    # ─────────────────────────────────────────────
    # Main enrichment method
    # ─────────────────────────────────────────────

    def enrich(self, batch_df: DataFrame) -> DataFrame:
        """
        Enrich a micro-batch transaction DataFrame.

        Steps:
          1. Left join with customer reference on account_id
          2. Left join with offer reference on offer_id + merchant_code
          3. Build SMS message text for eligible transactions

        Why left join?
        --------------
        A left join keeps ALL rows from the transaction batch even if
        no matching customer or offer is found.
        - Inner join would silently drop unmatched transactions
        - We want to keep all records for auditing — unmatched rows
          will simply have null values in the enriched columns

        Why broadcast()?
        ----------------
        Our reference tables are small (500 customers, 7 offers).
        broadcast() tells Spark to send a copy of the small table to
        every executor so the join happens locally — no expensive
        network shuffle of the large transaction data.
        """

        # ── Step 1: Join with customer reference ─────────────────────────────
        # Join key: account_id (present in both transaction and customer data)
        with_customer = (
            batch_df.join(
                F.broadcast(self._customer_df),   # broadcast small table
                on="account_id",
                how="left"                         # keep all transactions
            )
        )

        # ── Step 2: Join with offer reference ────────────────────────────────
        # Join keys: offer_id AND merchant_code
        # Using both keys prevents cross-matching offers to wrong merchants
        with_offer = (
            with_customer.join(
                F.broadcast(self._offer_df),
                on=["offer_id", "merchant_code"],
                how="left"
            )
        )

        # ── Step 3: Build SMS message text ───────────────────────────────────
        # Only build message when:
        #   - offer_id is not null (transaction matched an offer)
        #   - offer_status is ACTIVE (offer is currently valid)
        #   - customer_phone is not null (we have a number to SMS)
        enriched = (
            with_offer
            .withColumn(
                "sms_message",
                F.when(
                    F.col("offer_id").isNotNull() &
                    (F.col("offer_status") == "ACTIVE") &
                    F.col("customer_phone").isNotNull(),
                    # Build the SMS text by concatenating columns
                    F.concat(
                        F.lit("Dear "),
                        F.col("customer_name"),
                        F.lit(", your transaction at "),
                        F.col("merchant_name"),
                        F.lit(" qualifies for "),
                        F.col("offer_description"),
                        F.lit(". Valid until "),
                        F.col("offer_valid_until"),
                        F.lit(". -YourBank"),
                    )
                ).otherwise(F.lit(None))   # null for ineligible transactions
            )
        )

        return enriched

    # ─────────────────────────────────────────────
    # Utility methods
    # ─────────────────────────────────────────────

    def refresh(self):
        """
        Force reload of reference data from disk.
        Call this if the customer or offer files are updated.
        In production this would be triggered daily by Airflow.
        """
        logger.info("Refreshing reference data cache ...")
        if self._customer_df:
            self._customer_df.unpersist()
        if self._offer_df:
            self._offer_df.unpersist()
        self._load_reference_data()