import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["MINIO_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    .getOrCreate()
)

parser = argparse.ArgumentParser()
parser.add_argument("--load-date", required=True)
args = parser.parse_args()

load_date = datetime.strptime(args.load_date, "%Y-%m-%d").date()
start_date = load_date - timedelta(days=3)

path = "s3a://de-course/raw/events"

try:
    has_data = spark.read.parquet(path).limit(1).count() > 0
except Exception:
    has_data = False

if has_data:
    where = f"""
        WHERE event_time >= '{start_date}'::timestamp
          AND event_time < '{load_date}'::timestamp
    """
else:
    where = ""

query = f"""
    SELECT event_id,
           customer_id,
           event_time,
           event_type,
           product_id,
           session_id
    FROM public.events
    {where}
"""

df = (
    spark.read.format("jdbc")
    .option(
        "url",
        f"jdbc:postgresql://postgres:5432/{os.environ['POSTGRES_DB']}",
    )
    .option("user", os.environ["POSTGRES_USER"])
    .option("password", os.environ["POSTGRES_PASSWORD"])
    .option("driver", "org.postgresql.Driver")
    .option("query", query)
    .load()
)

df = df.withColumn("event_dt", F.to_date("event_time"))

(
    df.write
    .mode("overwrite")
    .partitionBy("event_dt")
    .parquet(path)
)

print(f"Сохранено: {path}, строк: {df.count()}")