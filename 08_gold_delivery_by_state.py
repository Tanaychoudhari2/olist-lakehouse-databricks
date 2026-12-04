# Databricks notebook source
from pyspark.sql import functions as F

o = (spark.table("workspace.silver.orders_clean")
     .filter(F.col("order_status") == "delivered")
     .select("order_id", "customer_id", "delivery_days", "is_late"))
c = spark.table("workspace.silver.customers").select("customer_id", "customer_state")

by_state = (o.join(c, "customer_id", "inner")
    .groupBy("customer_state")
    .agg(F.count("*").alias("delivered_orders"),
         F.round(F.avg("delivery_days"), 1).alias("avg_delivery_days"),
         F.round(100 * F.avg(F.col("is_late").cast("int")), 1).alias("pct_late"))
    .orderBy(F.desc("avg_delivery_days")))

by_state.write.format("delta").mode("overwrite").saveAsTable("workspace.gold.delivery_by_state")
print("States:", by_state.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT SUM(delivered_orders) AS total_delivered, COUNT(*) AS states
# MAGIC FROM workspace.gold.delivery_by_state;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.gold.delivery_by_state ORDER BY avg_delivery_days DESC;

# COMMAND ----------

