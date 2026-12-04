# Databricks notebook source
from pyspark.sql import functions as F, Window

o = (spark.table("workspace.silver.orders_clean")
     .filter(~F.col("order_status").isin("canceled", "unavailable"))
     .select("order_id", "is_late"))

order_score = (spark.table("workspace.silver.order_reviews")
               .groupBy("order_id").agg(F.avg("review_score").alias("order_score")))

seller_orders = (spark.table("workspace.silver.order_items")
                 .groupBy("order_id", "seller_id")
                 .agg(F.sum("price").alias("price")))

sellers = spark.table("workspace.silver.sellers").select("seller_id", "seller_city", "seller_state")

perf = (seller_orders
    .join(o, "order_id", "inner")
    .join(order_score, "order_id", "left")
    .groupBy("seller_id")
    .agg(F.count("*").alias("orders"),
         F.round(F.sum("price"), 2).alias("revenue"),
         F.round(F.avg("order_score"), 2).alias("avg_review_score"),
         F.round(100 * F.avg(F.col("is_late").cast("int")), 1).alias("pct_late"))
    .join(sellers, "seller_id", "left")
    .withColumn("revenue_rank", F.rank().over(Window.orderBy(F.desc("revenue")))))

perf.write.format("delta").mode("overwrite").saveAsTable("workspace.gold.seller_performance")
print("Sellers:", perf.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT (SELECT ROUND(SUM(revenue), 2) FROM workspace.gold.seller_performance) AS seller_revenue,
# MAGIC        (SELECT ROUND(SUM(product_revenue), 2) FROM workspace.gold.daily_sales) AS daily_revenue;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT seller_id, seller_state, orders, revenue, avg_review_score, pct_late, revenue_rank
# MAGIC FROM workspace.gold.seller_performance
# MAGIC ORDER BY revenue_rank
# MAGIC LIMIT 5;

# COMMAND ----------

