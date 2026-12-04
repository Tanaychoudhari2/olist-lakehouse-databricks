# Databricks notebook source
from pyspark.sql import functions as F

orders = (spark.table("workspace.silver.orders_clean")
          .filter(~F.col("order_status").isin("canceled", "unavailable"))
          .select("order_id", F.to_date("order_purchase_timestamp").alias("order_date")))
items = spark.table("workspace.silver.order_items")

daily = (orders.join(items, "order_id", "inner")
    .groupBy("order_date")
    .agg(F.countDistinct("order_id").alias("orders"),
         F.count("*").alias("items_sold"),
         F.round(F.sum("price"), 2).alias("product_revenue"),
         F.round(F.sum("freight_value"), 2).alias("freight_revenue"),
         F.round(F.sum("item_total"), 2).alias("gross_revenue"))
    .withColumn("avg_order_value", F.round(F.col("gross_revenue") / F.col("orders"), 2))
    .orderBy("order_date"))

daily.write.format("delta").mode("overwrite").saveAsTable("workspace.gold.daily_sales")
print("Gold days:", daily.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS days, MIN(order_date) AS first_day, MAX(order_date) AS last_day,
# MAGIC        SUM(orders) AS total_orders, ROUND(SUM(gross_revenue), 0) AS total_revenue
# MAGIC FROM workspace.gold.daily_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_date, orders, gross_revenue
# MAGIC FROM workspace.gold.daily_sales
# MAGIC ORDER BY gross_revenue DESC
# MAGIC LIMIT 5;

# COMMAND ----------

