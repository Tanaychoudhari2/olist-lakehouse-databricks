# Databricks notebook source
path = "/Volumes/workspace/bronze/raw_files/olist_orders_dataset.csv"

df = spark.read.csv(path, header=True, inferSchema=True)

display(df.limit(5))
print("Rows:", df.count())
df.printSchema()

# COMMAND ----------

df.write.format("delta").mode("overwrite").saveAsTable("workspace.bronze.orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) FROM workspace.bronze.orders;

# COMMAND ----------

from pyspark.sql import functions as F

base = "/Volumes/workspace/bronze/raw_files/"
files = [f.name for f in dbutils.fs.ls(base) if f.name.endswith(".csv")]

def table_name(fname):
    n = fname.replace(".csv", "")
    return n.replace("olist_", "").replace("_dataset", "")

for fname in files:
    tname = table_name(fname)
    df = (spark.read
          .option("header", True)
          .option("inferSchema", True)
          .option("multiLine", True)
          .option("escape", '"')
          .csv(base + fname))
    df = (df.withColumn("ingest_ts", F.current_timestamp())
            .withColumn("source_file", F.lit(fname)))
    (df.write.format("delta")
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"workspace.bronze.{tname}"))
    print(tname, df.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.bronze.orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_id, order_status, ingest_ts, source_file
# MAGIC FROM workspace.bronze.orders
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total,
# MAGIC        COUNT(DISTINCT order_id) AS unique_orders,
# MAGIC        SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) AS null_order_ids
# MAGIC FROM workspace.bronze.orders;

# COMMAND ----------

