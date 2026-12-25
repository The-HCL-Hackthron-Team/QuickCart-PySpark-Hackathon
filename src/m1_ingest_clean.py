"""Member 1: ingestion, data quality, cleansing, and A6 rules."""

import argparse

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common import CLEAN, RAW, REJECTED, REPORTS, get_logger, get_spark, schema

log = get_logger("m1")
DATASETS = ["orders", "customers", "products", "payments", "deliveries"]


def read_raw(spark, batch, name):
    dataframe = (
        spark.read.option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema(name))
        .csv(f"{RAW}/{batch}/{name}.csv")
        .cache()
    )
    input_count = dataframe.count()
    malformed_count = dataframe.filter(F.col("_corrupt_record").isNotNull()).count()
    null_counts = (
        dataframe.select(
            [
                F.sum(F.col(column).isNull().cast("long")).alias(column)
                for column in dataframe.columns
                if column != "_corrupt_record"
            ]
        )
        .first()
        .asDict()
    )
    log.info(
        "%s/%s rows=%d malformed=%d nulls=%s",
        batch,
        name,
        input_count,
        malformed_count,
        null_counts,
    )
    return dataframe


def parse_date(column):
    """Accept ISO dates and day/month/year dates from the source."""
    return F.coalesce(
        F.to_date(F.col(column), "yyyy-MM-dd"),
        F.to_date(F.col(column), "dd/MM/yyyy"),
    )


def missing(column):
    return F.col(column).isNull() | (F.trim(F.col(column)) == "")


def split(dataframe, rules):
    """Keep all failed-rule names in rejection_reason."""
    reasons = [
        F.when(F.coalesce(condition, F.lit(False)), F.lit(reason))
        for reason, condition in rules
    ]
    dataframe = dataframe.withColumn(
        "rejection_reason", F.concat_ws(";", *reasons)
    )
    accepted = dataframe.filter(F.col("rejection_reason") == "").drop(
        "rejection_reason", "_corrupt_record"
    )
    rejected = dataframe.filter(F.col("rejection_reason") != "")
    return accepted, rejected


def clean_orders(dataframe):
    typed = (
        dataframe.withColumn("qty", F.col("quantity").cast("double"))
        .withColumn("price", F.col("unit_price").cast("double"))
        .withColumn("disc", F.col("discount").cast("double"))
        .withColumn("dt", parse_date("order_date"))
    )
    rules = [
        ("malformed_record", F.col("_corrupt_record").isNotNull()),
        (
            "missing_key",
            missing("order_id") | missing("customer_id") | missing("product_id"),
        ),
        (
            "bad_quantity",
            F.col("qty").isNull()
            | (F.col("qty") <= 0)
            | (F.col("qty") % 1 != 0),
        ),
        ("bad_price", F.col("price").isNull() | (F.col("price") <= 0)),
        (
            "bad_discount",
            F.col("disc").isNull()
            | (F.col("disc") < 0)
            | (F.col("disc") > F.col("qty") * F.col("price")),
        ),
        ("bad_date", F.col("dt").isNull()),
        ("unexpected_channel", ~F.col("channel").isin("web", "mobile_app")),
    ]
    accepted, rejected = split(typed, rules)
    accepted = accepted.select(
        "order_id",
        F.col("dt").alias("order_date"),
        "customer_id",
        "product_id",
        F.col("qty").cast("int").alias("quantity"),
        F.col("price").alias("unit_price"),
        F.col("disc").alias("discount"),
        "channel",
        "city",
    )

    sort_columns = [F.col(column).asc() for column in accepted.columns]
    key_window = Window.partitionBy("order_id", "product_id")
    rank_window = key_window.orderBy(*sort_columns)
    ranked = (
        accepted.withColumn("rn", F.row_number().over(rank_window))
        .withColumn(
            "versions",
            F.size(F.collect_set(F.struct(*accepted.columns)).over(key_window)),
        )
    )
    duplicate_rows = (
        ranked.filter(F.col("rn") > 1)
        .withColumn(
            "rejection_reason",
            F.when(F.col("versions") > 1, "conflicting_duplicate").otherwise(
                "exact_duplicate"
            ),
        )
        .drop("rn", "versions")
    )
    accepted = ranked.filter(F.col("rn") == 1).drop("rn", "versions")
    rejected = rejected.drop("qty", "price", "disc", "dt").unionByName(
        duplicate_rows, allowMissingColumns=True
    )
    return accepted, rejected


def clean_master(dataframe, key, extra_rules=()):
    rules = [
        ("malformed_record", F.col("_corrupt_record").isNotNull()),
        ("missing_key", missing(key)),
        *extra_rules,
    ]
    accepted, rejected = split(dataframe, rules)
    window = Window.partitionBy(key).orderBy(
        *[F.col(column).asc() for column in accepted.columns]
    )
    ranked = accepted.withColumn("rn", F.row_number().over(window))
    duplicates = (
        ranked.filter(F.col("rn") > 1)
        .drop("rn")
        .withColumn("rejection_reason", F.lit("duplicate_key"))
    )
    return (
        ranked.filter(F.col("rn") == 1).drop("rn"),
        rejected.unionByName(duplicates, allowMissingColumns=True),
    )


def clean_all(spark, batch):
    raw = {name: read_raw(spark, batch, name) for name in DATASETS}
    output = {"orders": clean_orders(raw["orders"])}

    customers, rejected_customers = clean_master(
        raw["customers"],
        "customer_id",
        [("bad_date", parse_date("registration_date").isNull())],
    )
    output["customers"] = (
        customers.withColumn("registration_date", parse_date("registration_date")),
        rejected_customers,
    )

    products, rejected_products = clean_master(
        raw["products"],
        "product_id",
        [
            (
                "bad_price",
                F.coalesce(F.col("list_price").cast("double"), F.lit(-1)) <= 0,
            )
        ],
    )
    output["products"] = (
        products.withColumn("list_price", F.col("list_price").cast("double")),
        rejected_products,
    )

    payments, rejected_payments = clean_master(
        raw["payments"],
        "payment_id",
        [
            ("missing_key", missing("order_id")),
            ("bad_date", parse_date("payment_date").isNull()),
            (
                "bad_amount",
                F.coalesce(F.col("payment_amount").cast("double"), F.lit(-1)) <= 0,
            ),
            (
                "unexpected_status",
                ~F.col("payment_status").isin("success", "failed", "pending"),
            ),
        ],
    )
    output["payments"] = (
        payments.withColumn("payment_date", parse_date("payment_date")).withColumn(
            "payment_amount", F.col("payment_amount").cast("double")
        ),
        rejected_payments,
    )

    deliveries, rejected_deliveries = clean_master(
        raw["deliveries"],
        "delivery_id",
        [
            ("missing_key", missing("order_id")),
            (
                "bad_date",
                parse_date("dispatch_date").isNull()
                | (
                    ~missing("delivery_date")
                    & parse_date("delivery_date").isNull()
                ),
            ),
            (
                "unexpected_status",
                ~F.col("delivery_status").isin(
                    "delivered", "in_transit", "returned"
                ),
            ),
        ],
    )
    output["deliveries"] = (
        deliveries.withColumn("dispatch_date", parse_date("dispatch_date")).withColumn(
            "delivery_date", parse_date("delivery_date")
        ),
        rejected_deliveries,
    )

    counts = []
    for name, (accepted, rejected) in output.items():
        clean_path = f"{CLEAN}/{batch}/{name}"
        rejected_path = f"{REJECTED}/{batch}/{name}"
        accepted.write.mode("overwrite").parquet(clean_path)
        rejected.write.mode("overwrite").parquet(rejected_path)

        input_count = raw[name].count()
        accepted_count = spark.read.parquet(clean_path).count()
        rejected_count = spark.read.parquet(rejected_path).count()
        unexplained = input_count - accepted_count - rejected_count
        counts.append(
            (batch, name, input_count, accepted_count, rejected_count, unexplained)
        )
        log.info(
            "%s/%s input=%d accepted=%d rejected=%d unexplained=%d",
            batch,
            name,
            input_count,
            accepted_count,
            rejected_count,
            unexplained,
        )

    count_schema = (
        "batch string, dataset string, input long, accepted long, "
        "rejected long, unexplained long"
    )
    (
        spark.createDataFrame(counts, count_schema)
        .coalesce(1)
        .write.mode("overwrite")
        .csv(f"{REPORTS}/{batch}/counts", header=True)
    )
    quality_report(spark, batch)
    advanced_rules(spark, batch)


def quality_report(spark, batch):
    issue_frames = []
    for name in DATASETS:
        rejected = spark.read.parquet(f"{REJECTED}/{batch}/{name}")
        issue_frames.append(
            rejected.select(
                F.lit(name).alias("dataset"),
                F.explode(F.split("rejection_reason", ";")).alias("issue"),
            )
        )
    report = issue_frames[0]
    for issue_frame in issue_frames[1:]:
        report = report.unionByName(issue_frame)
    report = report.groupBy("dataset", "issue").count().orderBy("dataset", "issue")
    report.show(50, False)
    report.coalesce(1).write.mode("overwrite").csv(
        f"{REPORTS}/{batch}/quality", header=True
    )


def advanced_rules(spark, batch):
    """Write cross-record A6 quality findings."""
    raw_payments = spark.read.option("header", True).csv(
        f"{RAW}/{batch}/payments.csv"
    )
    orders = spark.read.parquet(f"{CLEAN}/{batch}/orders")
    deliveries = spark.read.parquet(f"{CLEAN}/{batch}/deliveries")

    def issue(dataframe, rule, key, severity, reason):
        return dataframe.select(
            F.lit(rule).alias("rule_id"),
            F.col(key).alias("record_key"),
            F.lit(severity).alias("severity"),
            F.lit(reason).alias("reason"),
        )

    unit_price_quantile = orders.approxQuantile("unit_price", [0.999], 0.0001)
    line_values = orders.withColumn(
        "value", F.col("quantity") * F.col("unit_price")
    )
    line_value_quantile = line_values.approxQuantile("value", [0.999], 0.0001)
    unit_price_limit = unit_price_quantile[0] if unit_price_quantile else 0
    line_value_limit = line_value_quantile[0] if line_value_quantile else 0
    log.info(
        "p99.9 unit_price=%.2f line_value=%.2f",
        unit_price_limit,
        line_value_limit,
    )

    issues = (
        issue(
            raw_payments.groupBy("payment_id")
            .count()
            .filter(F.col("count") > 1),
            "R01",
            "payment_id",
            "HIGH",
            "duplicate payment reference",
        )
        .unionByName(
            issue(
                deliveries.groupBy("order_id")
                .agg(F.countDistinct("delivery_status").alias("n"))
                .filter(F.col("n") > 1),
                "R02",
                "order_id",
                "MEDIUM",
                "conflicting delivery statuses",
            )
        )
        .unionByName(
            issue(
                line_values.filter(F.col("value") > line_value_limit),
                "R03",
                "order_id",
                "LOW",
                "unusually high line value (above p99.9)",
            )
        )
        .unionByName(
            issue(
                deliveries.filter(F.col("delivery_date") < F.col("dispatch_date")),
                "R04",
                "order_id",
                "HIGH",
                "delivered before dispatch",
            )
        )
    )
    issues.groupBy("rule_id", "severity", "reason").count().orderBy("rule_id").show(
        truncate=False
    )
    issues.write.mode("overwrite").parquet(f"{REPORTS}/{batch}/quality_issues")


def main():
    parser = argparse.ArgumentParser(description="Ingest and clean one QuickCart batch.")
    parser.add_argument("batch", nargs="?", default="batch_1")
    args = parser.parse_args()
    spark = get_spark()
    try:
        clean_all(spark, args.batch)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
