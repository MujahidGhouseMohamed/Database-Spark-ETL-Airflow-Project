import os
import pandas as pd
from pyspark.sql import SparkSession
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

JAR = os.path.expanduser("~/airflow/jars/postgresql-42.7.4.jar")
spark = (SparkSession.builder.appName("pg_to_snowflake")
         .config("spark.jars", JAR).getOrCreate())
spark.sparkContext.setLogLevel("WARN")

url = f"jdbc:postgresql://{os.environ['PG_HOST']}:5433/new_db"
props = {"user": os.environ["PG_USER"],
         "password": os.environ["PG_PWD"],
         "driver": "org.postgresql.Driver"}

# EXTRACT: read the finished table from Postgres
sdf = spark.read.jdbc(url, "category_revenue", properties=props)
rows = [r.asDict() for r in sdf.collect()]   # small table, safe to collect
spark.stop()

pdf = pd.DataFrame(rows)
print(f"Read {len(pdf)} rows from Postgres")

# Snowflake wants uppercase column names and plain floats
pdf.columns = [c.upper() for c in pdf.columns]
pdf["REVENUE"] = pdf["REVENUE"].astype(float)

# LOAD: write into Snowflake
conn = snowflake.connector.connect(
    account=os.environ["SNOWFLAKE_ACCOUNT"],
    user=os.environ["SNOWFLAKE_USER"],
    password=os.environ["SNOWFLAKE_PWD"],
    warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
)
cur = conn.cursor()
cur.execute("CREATE DATABASE IF NOT EXISTS GARDEN_SHOP")
cur.execute("CREATE SCHEMA IF NOT EXISTS GARDEN_SHOP.GOLD")
cur.execute("USE SCHEMA GARDEN_SHOP.GOLD")

ok, _, nrows, _ = write_pandas(
    conn, pdf, "CATEGORY_REVENUE",
    auto_create_table=True, overwrite=True,
)
print(f"Loaded {nrows} rows into Snowflake, success={ok}")
conn.close()
