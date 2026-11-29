from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

query = """
    SELECT order_id,
           product_id,
           quantity,
           unit_price,
           discount_amount
    FROM public.order_items
"""

df = (
    spark.read.format("jdbc")
    .options(
        url="jdbc:postgresql://postgres:5432/shop",
        user="student",
        password="studentpass",
        driver="org.postgresql.Driver",
        query=query,
    )
    .load()
)

path = "s3a://de-course/raw/order_items"

df.write.mode("overwrite").parquet(path)

print(f"Сохранено: {path}, строк: {df.count()}")