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
    spark.read.parquet(
        "s3a://de-course/intermediate/int_orders_with_payments"
    )
    .filter(
        (F.col("order_date") >= start_date)
        & (F.col("order_date") < load_date)
    )
)

result = (
    orders
    .filter(~F.col("is_test_order"))
    .select(
        "order_id",
        "customer_id",
        "order_date",
        "ordered_at",
        "order_status",
        "order_amount",
        "paid_amount",
        "refunded_amount",
        "net_paid_amount",
        "successful_payments_count",
        "first_paid_at",
        "is_confirmed",
    )
)

path = "s3a://de-course/marts/fct_orders"

(
    result.write
    .mode("overwrite")
    .partitionBy("order_date")
    .parquet(path)
)

print(f"Сохранено: {path}")