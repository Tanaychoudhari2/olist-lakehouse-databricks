# Databricks notebook source
from pyspark.sql import functions as F

items = spark.table("workspace.bronze.order_items")
products = spark.table("workspace.bronze.products").select("product_id", "product_category_name")
trans = (spark.table("workspace.bronze.product_category_name_translation")
         .select("product_category_name", "product_category_name_english"))

print("items:", items.count(), "| products:", products.count(), "| trans:", trans.count())

# COMMAND ----------

silver_items = (
    items
    .dropDuplicates(["order_id", "order_item_id"])
    .join(products, "product_id", "left")
    .join(trans, "product_category_name", "left")
    .withColumn("category",
        F.coalesce("product_category_name_english", "product_category_name", F.lit("unknown")))
    .withColumn("item_total", F.round(F.col("price") + F.col("freight_value"), 2))
    .select("order_id", "order_item_id", "product_id", "seller_id",
            "shipping_limit_date", "price", "freight_value", "item_total", "category")
    .withColumn("silver_ts", F.current_timestamp())
)

silver_items.write.format("delta").mode("overwrite").saveAsTable("workspace.silver.order_items")
print("Silver rows:", silver_items.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS rows_now, COUNT(DISTINCT order_id) AS orders_covered
# MAGIC FROM workspace.silver.order_items;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT category, ROUND(SUM(item_total), 0) AS revenue, COUNT(*) AS items
# MAGIC FROM workspace.silver.order_items
# MAGIC GROUP BY category
# MAGIC ORDER BY revenue DESC
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT o.order_status, COUNT(*) AS orders_without_items
# MAGIC FROM workspace.silver.orders o
# MAGIC LEFT ANTI JOIN workspace.silver.order_items i ON o.order_id = i.order_id
# MAGIC GROUP BY o.order_status
# MAGIC ORDER BY orders_without_items DESC;

# COMMAND ----------

