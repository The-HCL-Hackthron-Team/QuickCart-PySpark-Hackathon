import sys
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common import CLEAN, REPORTS, get_logger, get_spark

log = get_logger("m2")


def load(spark, batch):
    names = ["orders", "customers", "products", "payments", "deliveries"]
    return {
        name: spark.read.parquet(f"{CLEAN}/{batch}/{name}")
        for name in names
    }


def per_order(payments, deliveries):
    # Aggregate payments to one row per order
    pay = payments.groupBy("order_id").agg(
        F.count("*").alias("payment_count"),
        F.round(
            F.sum(
                F.when(
                    F.col("payment_status") == "success",
                    F.col("payment_amount")
                ).otherwise(0)
            ), 2
        ).alias("paid_amount"),
        F.concat_ws(
            ",",
            F.sort_array(F.collect_set("payment_status"))
        ).alias("payment_status")
    )

    # Keep the latest delivery record per order
    w = Window.partitionBy("order_id").orderBy(
        F.col("dispatch_date").desc(),
        F.col("delivery_id").desc()
    )

    dlv = (
        deliveries
        .withColumn("rn", F.row_number().over(w))
        .filter("rn = 1")
        .drop("rn", "delivery_id")
    )

    return pay, dlv


def integrate(d):
    cust = d["customers"].select(
        "customer_id",
        "customer_name",
        "customer_segment",
        F.col("city").alias("customer_city"),
        F.lit(True).alias("customer_found")
    )

    prod = d["products"].select(
        "product_id",
        "product_name",
        "category",
        "brand",
        F.lit(True).alias("product_found")
    )

    pay, dlv = per_order(d["payments"], d["deliveries"])

    fact = (
        d["orders"]
        .join(F.broadcast(cust), "customer_id", "left")
        .join(F.broadcast(prod), "product_id", "left")
        .join(pay, "order_id", "left")
        .join(dlv, "order_id", "left")
        .fillna(False, ["customer_found", "product_found"])
        .fillna("UNKNOWN", ["category", "customer_city"])
        .fillna("MISSING", ["payment_status", "delivery_status"])
    )

    fact = (
        fact
        .withColumn(
            "gross_amount",
            F.round(F.col("quantity") * F.col("unit_price"), 2)
        )
        .withColumn("discount_amount", F.round("discount", 2))
        .withColumn(
            "net_sales",
            F.round(F.col("gross_amount") - F.col("discount_amount"), 2)
        )
        .withColumn(
            "delivery_days",
            F.datediff("delivery_date", "dispatch_date")
        )
        .withColumn(
            "order_month",
            F.date_format("order_date", "yyyy-MM")
        )
    )

    # Exclude negative delivery durations from averages
    return fact.withColumn(
        "delivery_days",
        F.when(F.col("delivery_days") >= 0, F.col("delivery_days"))
    )


def total(df):
    return df.agg(F.round(F.sum("net_sales"), 2)).first()[0]


def show_row_multiplication(d, fact):
    naive = (
        d["orders"]
        .join(d["payments"], "order_id", "left")
        .withColumn(
            "net_sales",
            F.col("quantity") * F.col("unit_price") - F.col("discount")
        )
    )

    log.info(
        "Original orders rows=%d",
        d["orders"].count()
    )
    log.info(
        "BEFORE fix rows=%d net=%.2f",
        naive.count(), total(naive)
    )
    log.info(
        "AFTER fix rows=%d net=%.2f",
        fact.count(), total(fact)
    )


def business_outputs(fact):
    agg = [
        F.round(F.sum("net_sales"), 2).alias("net_sales"),
        F.countDistinct("order_id").alias("orders")
    ]

    out = {}

    # Daily sales and running revenue
    out["daily_sales"] = (
        fact.groupBy("order_date")
        .agg(*agg)
        .withColumn(
            "running_revenue",
            F.round(
                F.sum("net_sales").over(
                    Window.partitionBy(F.lit(1))
                    .orderBy("order_date")
                    .rowsBetween(
                        Window.unboundedPreceding,
                        Window.currentRow
                    )
                ), 2
            )
        )
    )

    # Monthly sales
    out["monthly_sales"] = (
        fact.groupBy("order_month").agg(*agg)
    )

    # Category and channel revenue
    out["category_channel"] = (
        fact.groupBy("category", "channel").agg(*agg)
    )

    # Top 10 products in each category
    products = (
        fact.groupBy("category", "product_id", "product_name")
        .agg(*agg)
    )

    w = Window.partitionBy("category").orderBy(
        F.desc("net_sales"), "product_id"
    )

    out["top_products"] = (
        products.withColumn("rank", F.row_number().over(w))
        .filter("rank <= 10")
    )

    # Top 10 customers in each city
    customers = (
        fact.filter("customer_found")
        .groupBy("customer_city", "customer_id")
        .agg(*agg)
    )

    w = Window.partitionBy("customer_city").orderBy(
        F.desc("net_sales"), "customer_id"
    )

    out["top_customers"] = (
        customers.withColumn("rank", F.row_number().over(w))
        .filter("rank <= 10")
    )

    # Customer summary
    out["customer_summary"] = (
        fact.groupBy("customer_id")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.sum("net_sales"), 2).alias("lifetime_spend"),
            F.max("order_date").alias("latest_order_date")
        )
        .withColumn(
            "is_repeat",
            F.col("order_count") > 1
        )
    )

    # Latest order for each customer
    w = Window.partitionBy("customer_id").orderBy(
        F.desc("order_date"), F.desc("order_id")
    )

    out["latest_order"] = (
        fact.select("customer_id", "order_id", "order_date")
        .distinct()
        .withColumn("rn", F.row_number().over(w))
        .filter("rn = 1")
        .drop("rn")
    )

    # Payment and delivery summaries
    order_info = fact.select(
        "order_id",
        "payment_status",
        "payment_count",
        "delivery_status",
        "delivery_days"
    ).distinct()

    out["payment_summary"] = (
        order_info.groupBy("payment_status").count()
    )

    out["delivery_summary"] = (
        order_info.groupBy("delivery_status")
        .agg(
            F.count("*").alias("orders"),
            F.round(F.avg("delivery_days"), 2).alias("avg_days")
        )
    )

    return out


def exceptions(d, fact):
    orders = d["orders"].select("order_id").distinct()

    return {
        "missing_payment": (
            fact.filter("payment_status = 'MISSING'")
            .select("order_id").distinct()
        ),
        "unmatched_payment": (
            d["payments"].join(orders, "order_id", "left_anti")
        ),
        "missing_delivery": (
            fact.filter("delivery_status = 'MISSING'")
            .select("order_id").distinct()
        ),
        "unmatched_delivery": (
            d["deliveries"].join(orders, "order_id", "left_anti")
        ),
        "unknown_master": (
            fact.filter("NOT customer_found OR NOT product_found")
            .select("order_id", "customer_id", "product_id")
        )
    }


def sql_checks(spark, d, fact, out):
    for name, df in d.items():
        df.createOrReplaceTempView(name)

    fact.createOrReplaceTempView("fact")
    out["top_products"].createOrReplaceTempView("top_products")

    queries = {
        "duplicate_line_keys": """
            SELECT COUNT(*) FROM (
                SELECT order_id, product_id
                FROM orders
                GROUP BY order_id, product_id
                HAVING COUNT(*) > 1
            )
        """,

        "unknown_customer_or_product": """
            SELECT COUNT(*) FROM orders o
            LEFT JOIN customers c USING (customer_id)
            LEFT JOIN products p USING (product_id)
            WHERE c.customer_id IS NULL OR p.product_id IS NULL
        """,

        "net_before_integration": """
            SELECT ROUND(
                SUM(ROUND(quantity * unit_price, 2) - ROUND(discount, 2)), 2
            ) FROM orders
        """,

        "net_after_integration": """
            SELECT ROUND(SUM(net_sales), 2) FROM fact
        """,

        "orders_with_multiple_payments": """
            SELECT COUNT(*) FROM (
                SELECT order_id FROM payments
                GROUP BY order_id HAVING COUNT(*) > 1
            )
        """,

        "orders_missing_payment": """
            SELECT COUNT(DISTINCT order_id)
            FROM fact WHERE payment_status = 'MISSING'
        """,

        "orders_missing_delivery": """
            SELECT COUNT(DISTINCT order_id)
            FROM fact WHERE delivery_status = 'MISSING'
        """,

        "top_rank_mismatches": """
            WITH a AS (
                SELECT category, product_id,
                       ROUND(SUM(net_sales), 2) AS s
                FROM fact GROUP BY category, product_id
            ),
            m AS (
                SELECT category, MAX(s) AS s
                FROM a GROUP BY category
            )
            SELECT COUNT(*)
            FROM top_products t
            JOIN m USING (category)
            WHERE t.rank = 1 AND t.net_sales <> m.s
        """
    }

    for name, query in queries.items():
        result = spark.sql(query).first()[0]
        log.info("SQL %s = %s", name, result)


def run(spark, batch):
    d = load(spark, batch)

    fact = integrate(d).cache()

    show_row_multiplication(d, fact)

    out = business_outputs(fact)

    for group, items in (
        ("business", out),
        ("exceptions", exceptions(d, fact))
    ):
        for name, df in items.items():
            path = f"{REPORTS}/{batch}/{group}/{name}"

            df.coalesce(1).write.mode("overwrite").csv(
                path, header=True
            )

            log.info(
                "%s/%s rows=%d",
                group, name, df.count()
            )

    out["top_products"].orderBy(
        "category", "rank"
    ).show(5)

    sql_checks(spark, d, fact, out)

    fact.unpersist()


if __name__ == "__main__":
    spark = get_spark()
    batch = sys.argv[1] if len(sys.argv) > 1 else "batch_1"

    try:
        run(spark, batch)
    finally:
        spark.stop()
