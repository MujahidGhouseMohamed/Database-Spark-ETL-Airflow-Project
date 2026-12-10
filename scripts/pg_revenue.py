from pyspark.sql import functions as F
from pg_common import get_spark, read, write

spark = get_spark("pg_revenue")

lines = read(spark, "order_lines_clean")
revenue = (
    lines.groupBy("category_name")
    .agg(F.round(F.sum("line_total"), 2).alias("revenue"),
         F.countDistinct("order_id").alias("orders"))
    .orderBy(F.desc("revenue"))
)
revenue.show()
write(revenue, "category_revenue")
spark.stop()
