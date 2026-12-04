# Databricks notebook source
from pyspark.sql import functions as F

base = "/Volumes/workspace/bronze/raw_files/"
landing = base + "landing/orders/"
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

print("orders_stream rows:", spark.table("workspace.bronze.orders_stream").count())

# COMMAND ----------

