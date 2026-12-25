"""Shared settings for the QuickCart PySpark project."""

import logging
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

BASE = os.environ.get("QK_BASE", "data")
RAW = f"{BASE}/raw"
CLEAN = f"{BASE}/clean"
REJECTED = f"{BASE}/rejected"
CURATED = f"{BASE}/curated"
REPORTS = f"{BASE}/reports"

COLUMNS = {
    "orders": [
        "order_id",
        "order_date",
        "customer_id",
        "product_id",
        "quantity",
        "unit_price",
        "discount",
        "channel",
        "city",
    ],
    "customers": [
        "customer_id",
        "customer_name",
        "email",
        "city",
        "customer_segment",
        "registration_date",
    ],
    "products": [
        "product_id",
        "product_name",
        "category",
        "brand",
        "list_price",
        "active_flag",
    ],
    "payments": [
        "payment_id",
        "order_id",
        "payment_date",
        "payment_method",
        "payment_amount",
        "payment_status",
    ],
    "deliveries": [
        "delivery_id",
        "order_id",
        "dispatch_date",
        "delivery_date",
        "delivery_status",
        "courier_partner",
    ],
}


def schema(name):
    """Read source columns as text and retain malformed CSV input."""
    fields = [StructField(column, StringType(), True) for column in COLUMNS[name]]
    fields.append(StructField("_corrupt_record", StringType(), True))
    return StructType(fields)


def get_spark(app="quickcart"):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def get_logger(name):
    logger = logging.getLogger(name)
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        formatter = logging.Formatter(
            "%(asctime)s %(levelname)s %(name)s - %(message)s"
        )
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)
        file_handler = logging.FileHandler("pipeline.log")
        file_handler.setFormatter(formatter)
        logger.addHandler(stream_handler)
        logger.addHandler(file_handler)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    return logger
