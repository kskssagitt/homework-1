from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

query = """
    SELECT category_id,
           parent_category_id,
           category_name
    FROM public.product_categories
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

path = "s3a://de-course/raw/product_categories"

df.write.mode("overwrite").parquet(path)

print(f"Сохранено: {path}, строк: {df.count()}")