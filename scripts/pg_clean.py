from pyspark.sql import functions as F
from pg_common import get_spark, read, write

spark = get_spark("pg_clean")

orders = read(spark, "orders").filter(F.col("status") != "cancelled")
items = read(spark, "order_items")
products = read(spark, "products").select("product_id", "product_name", "category_id")
cats = read(spark, "categories")

lines = (
    orders.select("order_id", "customer_id", "order_date")
    .join(items, "order_id")
    .join(products, "product_id")
    .join(cats, "category_id")
    .withColumn("line_total", F.col("quantity") * F.col("unit_price"))
    .select("order_id", "customer_id", "order_date", "product_id",
            "product_name", "category_name", "quantity", "unit_price", "line_total")
)
write(lines, "order_lines_clean")
spark.stop()
