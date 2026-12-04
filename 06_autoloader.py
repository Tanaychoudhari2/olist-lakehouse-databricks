# Databricks notebook source
from pyspark.sql import functions as F

base = "/Volumes/workspace/bronze/raw_files/"
landing = base + "landing/orders/"

def land_batch(year):
    tmp = f"{base}_tmp/orders_{year}"
    (spark.read.option("header", True).csv(base + "olist_orders_dataset.csv")
         .filter(F.col("order_purchase_timestamp").startswith(str(year)))
         .coalesce(1)
         .write.mode("overwrite").option("header", True).csv(tmp))
    part = [f.path for f in dbutils.fs.ls(tmp) if f.name.startswith("part-")][0]
    dbutils.fs.cp(part, f"{landing}orders_{year}.csv")
    print("landed:", f"orders_{year}.csv")

# COMMAND ----------

land_batch(2016)
display(dbutils.fs.ls(landing))

# COMMAND ----------

chk = base + "_checkpoints/orders_stream/"

df = (spark.readStream.format("cloudFiles")
      .option("cloudFiles.format", "csv")
      .option("header", True)
      .option("cloudFiles.inferColumnTypes", True)
      .option("cloudFiles.schemaLocation", chk + "schema")
      .load(landing)
      .withColumn("ingest_ts", F.current_timestamp())
      .withColumn("source_file", F.col("_metadata.file_path")))

(df.writeStream
   .option("checkpointLocation", chk + "state")
   .trigger(availableNow=True)
   .toTable("workspace.bronze.orders_stream")
   .awaitTermination())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT source_file, COUNT(*) AS rows_loaded
# MAGIC FROM workspace.bronze.orders_stream
# MAGIC GROUP BY source_file
# MAGIC ORDER BY source_file;

# COMMAND ----------

land_batch(2017)

# COMMAND ----------

land_batch(2018)

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.bronze.orders_stream;

# COMMAND ----------

