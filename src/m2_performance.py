import time
from pyspark.sql import functions as F
from common import CLEAN, get_spark


def timed(label, df):
    print(f"\n===== {label} =====")
    df.explain()

    runs = []

    for _ in range(3):
        start = time.time()
        df.write.format("noop").mode("overwrite").save()
        runs.append(time.time() - start)

    print(f"{label}: median {sorted(runs)[1]:.2f}s")


def main():
    spark = get_spark("perf")

    orders = spark.read.parquet(f"{CLEAN}/batch_1/orders")
    products = spark.read.parquet(f"{CLEAN}/batch_1/products")

    # BEFORE: Sort-Merge Join
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.enabled", "false")

    slow = (
        orders.join(products.hint("merge"), "product_id")
        .filter(F.col("order_date") >= "2025-10-01")
        .groupBy("category")
        .agg(
            F.sum(F.col("quantity") * F.col("unit_price"))
        )
    )

    # AFTER: Early filtering and Broadcast Hash Join
    fast = (
        orders.filter(F.col("order_date") >= "2025-10-01")
        .select("product_id", "quantity", "unit_price")
        .join(
            F.broadcast(products.select("product_id", "category")),
            "product_id"
        )
        .groupBy("category")
        .agg(
            F.sum(F.col("quantity") * F.col("unit_price"))
        )
    )

    timed("warm-up", orders.groupBy("city").count())
    timed("BEFORE", slow)
    timed("AFTER", fast)

    spark.stop()


if __name__ == "__main__":
    main()
