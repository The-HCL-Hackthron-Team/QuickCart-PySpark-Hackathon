"""End to end: python src/run_pipeline.py batch_1 [--force]"""
import sys

from common import get_logger, get_spark
from m1_ingest_clean import clean_all
from m2_analytics import run as analytics
from m3_publish import publish, reconcile, verify

if __name__ == "__main__":
    batch = sys.argv[1] if len(sys.argv) > 1 else "batch_1"
    spark, log = get_spark(), get_logger("pipeline")
    log.info("START %s", batch)
    clean_all(spark, batch)
    analytics(spark, batch)
    publish(spark, batch, force="--force" in sys.argv)
    verify(spark)
    reconcile(spark, batch)
    log.info("END %s", batch)
