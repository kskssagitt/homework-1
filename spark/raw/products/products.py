from pyspark.sql import SparkSession


spark = SparkSession.builder.getOrCreate()

query = """
    SELECT product_id,
           category,
           brand,
           product_name
    FROM public.products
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

path = "s3a://de-course/raw/products"

df.write.mode("overwrite").parquet(path)

print(f"Сохранено: {path}, строк: {df.count()}")