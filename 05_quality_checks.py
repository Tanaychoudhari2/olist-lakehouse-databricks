# Databricks notebook source
from pyspark.sql import functions as F

orders = spark.table("workspace.silver.orders")
has_items = (spark.table("workspace.silver.order_items")
             .select("order_id").distinct()
             .withColumn("has_items", F.lit(True)))

checked = (orders.join(has_items, "order_id", "left")
    .withColumn("dq_reason", F.concat_ws("; ",
        F.when((F.col("order_status") == "delivered") &
               F.col("order_delivered_customer_date").isNull(),
               F.lit("delivered_without_delivery_date")),
        F.when(F.col("delivery_days") < 0,
               F.lit("delivered_before_purchase")),
        F.when(F.col("order_purchase_timestamp").isNull(),
               F.lit("missing_purchase_ts")),
        F.when(F.col("order_status").isin("shipped", "delivered") &
               F.col("has_items").isNull(),
               F.lit("shipped_or_delivered_without_items"))
    )))

clean = checked.filter(F.col("dq_reason") == "").drop("has_items", "dq_reason")
bad = (checked.filter(F.col("dq_reason") != "").drop("has_items")
       .withColumn("quarantine_ts", F.current_timestamp()))

clean.write.format("delta").mode("overwrite").saveAsTable("workspace.silver.orders_clean")
bad.write.format("delta").mode("overwrite").saveAsTable("workspace.silver.orders_quarantine")

print("total:", orders.count(), "| clean:", clean.count(), "| quarantine:", bad.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT dq_reason, order_status, COUNT(*) AS n
# MAGIC FROM workspace.silver.orders_quarantine
# MAGIC GROUP BY dq_reason, order_status
# MAGIC ORDER BY n DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'items_bad_price' AS rule, COUNT(*) AS n FROM workspace.silver.order_items WHERE price IS NULL OR price <= 0
# MAGIC UNION ALL SELECT 'items_negative_freight', COUNT(*) FROM workspace.silver.order_items WHERE freight_value < 0
# MAGIC UNION ALL SELECT 'payments_negative_value', COUNT(*) FROM workspace.silver.order_payments WHERE payment_value < 0 OR payment_value IS NULL
# MAGIC UNION ALL SELECT 'payments_zero_value', COUNT(*) FROM workspace.silver.order_payments WHERE payment_value = 0
# MAGIC UNION ALL SELECT 'reviews_bad_score', COUNT(*) FROM workspace.silver.order_reviews WHERE review_score IS NULL OR review_score NOT BETWEEN 1 AND 5
# MAGIC UNION ALL SELECT 'orders_without_customer', COUNT(*) FROM workspace.silver.orders o LEFT ANTI JOIN workspace.silver.customers c ON o.customer_id = c.customer_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT p.order_id, p.payment_type, p.payment_value, p.payment_installments, o.order_status
# MAGIC FROM workspace.silver.order_payments p
# MAGIC JOIN workspace.silver.orders o ON p.order_id = o.order_id
# MAGIC WHERE p.payment_value = 0;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.silver.dq_summary AS
# MAGIC SELECT current_timestamp() AS run_ts, 'orders' AS table_name,
# MAGIC        'delivered_without_delivery_date' AS rule, COUNT(*) AS violations
# MAGIC FROM workspace.silver.orders_quarantine WHERE dq_reason LIKE '%delivered_without_delivery_date%'
# MAGIC UNION ALL
# MAGIC SELECT current_timestamp(), 'orders', 'shipped_or_delivered_without_items', COUNT(*)
# MAGIC FROM workspace.silver.orders_quarantine WHERE dq_reason LIKE '%without_items%'
# MAGIC UNION ALL
# MAGIC SELECT current_timestamp(), 'order_items', 'bad_price_or_negative_freight', COUNT(*)
# MAGIC FROM workspace.silver.order_items WHERE price IS NULL OR price <= 0 OR freight_value < 0
# MAGIC UNION ALL
# MAGIC SELECT current_timestamp(), 'order_payments', 'negative_or_null_value', COUNT(*)
# MAGIC FROM workspace.silver.order_payments WHERE payment_value < 0 OR payment_value IS NULL
# MAGIC UNION ALL
# MAGIC SELECT current_timestamp(), 'order_payments', 'zero_value', COUNT(*)
# MAGIC FROM workspace.silver.order_payments WHERE payment_value = 0
# MAGIC UNION ALL
# MAGIC SELECT current_timestamp(), 'order_reviews', 'bad_score', COUNT(*)
# MAGIC FROM workspace.silver.order_reviews WHERE review_score IS NULL OR review_score NOT BETWEEN 1 AND 5
# MAGIC UNION ALL
# MAGIC SELECT current_timestamp(), 'orders', 'orphan_customer', COUNT(*)
# MAGIC FROM workspace.silver.orders o LEFT ANTI JOIN workspace.silver.customers c ON o.customer_id = c.customer_id;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.silver.dq_summary ORDER BY violations DESC;

# COMMAND ----------

