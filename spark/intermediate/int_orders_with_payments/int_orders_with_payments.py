import argparse
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
)

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True)
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

orders = (
    spark.read.parquet("s3a://de-course/staging/stg_orders")
    .filter(
        (F.col("order_date") >= start_date)
        & (F.col("order_date") < load_date)
    )
)

payments = (
    spark.read.parquet("s3a://de-course/staging/stg_payments")
    .filter(
        (
            (F.col("paid_dt") >= start_date)
            & (F.col("paid_dt") < load_date)
        )
        | F.col("paid_dt").isNull()
    )
)

successful = (
    (F.col("payment_status") == "success")
    & (~F.col("is_refund"))
)

order_payments = (
    payments
    .groupBy("order_id")
    .agg(
        F.count(F.when(successful, 1))
        .alias("successful_payments_count"),

        F.coalesce(
            F.sum(F.when(successful, F.col("amount"))),
            F.lit(0),
        ).alias("paid_amount"),

        F.coalesce(
            F.sum(
                F.when(F.col("is_refund"), F.col("amount"))
            ) * -1,
            F.lit(0),
        ).alias("refunded_amount"),

        F.min(F.when(successful, F.col("paid_at")))
        .alias("first_paid_at"),

        F.count(
            F.when(F.col("payment_status") == "success", 1)
        ).alias("success_operations_count"),

        F.count(
            F.when(F.col("payment_status") == "failed", 1)
        ).alias("failed_operations_count"),

        F.count(
            F.when(F.col("payment_status") == "pending", 1)
        ).alias("pending_operations_count"),
    )
)

result = (
    orders
    .join(order_payments, "order_id", "left")
    .select(
        "order_id",
        "customer_id",
        "ordered_at",
        "order_date",
        "order_status",
        "order_amount",
        "is_test_order",

        F.coalesce(
            F.col("successful_payments_count"), F.lit(0)
        ).alias("successful_payments_count"),

        F.coalesce(
            F.col("paid_amount"), F.lit(0)
        ).alias("paid_amount"),

        F.coalesce(
            F.col("refunded_amount"), F.lit(0)
        ).alias("refunded_amount"),

        (
            F.coalesce(F.col("paid_amount"), F.lit(0))
            - F.coalesce(F.col("refunded_amount"), F.lit(0))
        ).alias("net_paid_amount"),

        "first_paid_at",

        (
            (F.col("order_status") == "paid")
            & (
                F.coalesce(
                    F.col("successful_payments_count"), F.lit(0)
                ) > 0
            )
        ).alias("is_confirmed"),

        F.coalesce(
            F.col("success_operations_count"), F.lit(0)
        ).alias("success_operations_count"),

        F.coalesce(
            F.col("failed_operations_count"), F.lit(0)
        ).alias("failed_operations_count"),

        F.coalesce(
            F.col("pending_operations_count"), F.lit(0)
        ).alias("pending_operations_count"),
    )
)

path = "s3a://de-course/intermediate/int_orders_with_payments"

(
    result.write
    .mode("overwrite")
    .partitionBy("order_date")
    .parquet(path)
)

print(f"Сохранено: {path}")