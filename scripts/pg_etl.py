import os
from pyspark.sql import SparkSession, functions as F

JAR = os.path.expanduser("~/airflow/jars/postgresql-42.7.4.jar")
spark = (SparkSession.builder.appName("pg_etl")
         .config("spark.jars", JAR).getOrCreate())
spark.sparkContext.setLogLevel("WARN")

url = f"jdbc:postgresql://{os.environ['PG_HOST']}:5433/new_db"
props = {"user": os.environ["PG_USER"],
         "password": os.environ["PG_PWD"],
         "driver": "org.postgresql.Driver"}

def read(table):
    return spark.read.jdbc(url, table, properties=props)

# EXTRACT
orders, items = read("orders"), read("order_items")
products, cats = read("products"), read("categories")

# TRANSFORM: drop cancelled orders, compute revenue per category
revenue = (
    orders.filter(F.col("status") != "cancelled")
    .join(items, "order_id")
    .join(products.select("product_id", "category_id"), "product_id")
    .join(cats, "category_id")
    .withColumn("line_total", F.col("quantity") * F.col("unit_price"))
    .groupBy("category_name")
    .agg(F.round(F.sum("line_total"), 2).alias("revenue"),
         F.countDistinct("order_id").alias("orders"))
    .orderBy(F.desc("revenue"))
)
revenue.show()

# LOAD
revenue.write.jdbc(url, "category_revenue", mode="overwrite", properties=props)
spark.stop()
