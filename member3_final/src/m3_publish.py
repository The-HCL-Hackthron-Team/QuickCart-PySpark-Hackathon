"""Member 3: Missions 6, 8, 9. Extension A2. Issues T02 and T08."""
import json
import os
import sys
from datetime import datetime, timedelta

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import BASE, CLEAN, CURATED, REJECTED, REPORTS, get_logger, get_spark
from m2_analytics import integrate, load

log = get_logger("m3")
FACT = f"{CURATED}/fact_sales"
STATE = f"{BASE}/state.json"
KEY = ["order_id", "product_id"]
LOOKBACK_DAYS = 7


def read_state():
    if os.path.exists(STATE):
        with open(STATE) as f:
            return json.load(f)
    return {"watermark": None, "batches": {}}


def save_state(state):
    os.makedirs(BASE, exist_ok=True)
    with open(STATE + ".tmp", "w") as f:
        json.dump(state, f, indent=2)
    os.replace(STATE + ".tmp", STATE)  # atomic on one disk


def publish(spark, batch, force=False):
    state = read_state()
    if batch in state["batches"] and not force:
        log.info("%s already processed, skipping", batch)
        return

    new = integrate(load(spark, batch)).withColumn("batch_id", F.lit(batch))
    if state["watermark"]:
        cutoff = datetime.fromisoformat(state["watermark"]) - timedelta(days=LOOKBACK_DAYS)
        new = new.filter(F.col("order_date") >= F.lit(cutoff.date()))
    new = new.cache()
    n_new = new.count()
    if n_new == 0:
        log.info("nothing new in %s", batch)
        return

    merged = new
    if os.path.exists(FACT):
        months = [r[0] for r in new.select("order_month").distinct().collect()]
        old = (spark.read.parquet(FACT)
               .withColumn("order_month", F.col("order_month").cast("string"))
               .filter(F.col("order_month").isin(months)))
        merged = old.unionByName(new)

    # same business key twice: the latest batch wins (idempotent reruns)
    # length first, so that batch_10 ranks after batch_2
    w = Window.partitionBy(*KEY).orderBy(
        F.length("batch_id").desc(), F.col("batch_id").desc())
    merged = (merged.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
              .localCheckpoint())  # detach from the files we are about to overwrite

    (merged.repartition("order_month")  # T02: one file per month
     .write.mode("overwrite").partitionBy("order_month").parquet(FACT))

    latest = str(new.agg(F.max("order_date")).first()[0])
    state["watermark"] = max(filter(None, [state["watermark"], latest]))
    state["batches"][batch] = {"rows": n_new, "at": datetime.now().isoformat(timespec="seconds")}
    save_state(state)
    log.info("published %s rows=%d watermark=%s", batch, n_new, state["watermark"])


def verify(spark):
    df = spark.read.parquet(FACT)
    df.printSchema()
    df.select("order_id", "order_month", "category", "net_sales").show(5)
    rows, keys = df.count(), df.select(*KEY).distinct().count()
    log.info("curated rows=%d distinct_keys=%d files=%d", rows, keys, len(df.inputFiles()))
    assert rows == keys, "duplicate business keys in output"


def reconcile(spark, batch):
    src = spark.read.option("header", True).csv(f"{BASE}/raw/{batch}/orders.csv").count()
    ok = spark.read.parquet(f"{CLEAN}/{batch}/orders")
    bad = spark.read.parquet(f"{REJECTED}/{batch}/orders").count()
    joined = integrate(load(spark, batch)).count()
    out = spark.read.parquet(FACT).filter(F.col("batch_id") == batch).count()
    accepted = ok.count()
    rows = [("source_rows", src, "raw CSV lines"),
            ("accepted_rows", accepted, "passed all rules"),
            ("rejected_rows", bad, "see quality report"),
            ("source_minus_accepted_minus_rejected", src - accepted - bad, "must be 0"),
            ("joined_rows", joined, "left joins keep every accepted line"),
            ("join_multiplication", joined - accepted, "must be 0"),
            ("output_rows", out, "rows in curated table from this batch")]
    rep = spark.createDataFrame(rows, "measure string, value long, explanation string")
    rep.show(truncate=False)
    rep.coalesce(1).write.mode("overwrite").csv(f"{REPORTS}/{batch}/reconciliation", header=True)


def small_files_demo(spark):
    """T02 evidence: same data, bad layout vs good layout."""
    df = spark.read.parquet(FACT).cache()
    for label, out in [("before", df.repartition(50)), ("after", df.repartition("order_month"))]:
        path = f"{BASE}/demo_{label}"
        out.write.mode("overwrite").partitionBy("order_month").parquet(path)
        log.info("T02 %s: %d files", label, len(spark.read.parquet(path).inputFiles()))


def append_demo(spark):
    """T08 evidence: append duplicates on rerun."""
    df = spark.read.parquet(FACT).limit(1000).localCheckpoint()
    path = f"{BASE}/demo_append"
    df.write.mode("overwrite").parquet(path)
    df.write.mode("append").parquet(path)
    log.info("T08 before fix: %d rows after rerun (expected 1000)",
             spark.read.parquet(path).count())


if __name__ == "__main__":
    s = get_spark()
    b = sys.argv[1] if len(sys.argv) > 1 else "batch_1"
    publish(s, b, force="--force" in sys.argv)
    verify(s)
    reconcile(s, b)
    if "--evidence" in sys.argv:
        small_files_demo(s)
        append_demo(s)
