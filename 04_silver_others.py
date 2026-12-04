# Databricks notebook source
from pyspark.sql import functions as F

customers = (spark.table("workspace.bronze.customers")
    .dropDuplicates(["customer_id"])
    .withColumn("customer_city", F.lower(F.trim("customer_city")))
    .withColumn("customer_state", F.upper(F.trim("customer_state")))
    .withColumn("silver_ts", F.current_timestamp()))
customers.write.format("delta").mode("overwrite").saveAsTable("workspace.silver.customers")

sellers = (spark.table("workspace.bronze.sellers")
    .dropDuplicates(["seller_id"])
    .withColumn("seller_city", F.lower(F.trim("seller_city")))
    .withColumn("seller_state", F.upper(F.trim("seller_state")))
    .withColumn("silver_ts", F.current_timestamp()))
sellers.write.format("delta").mode("overwrite").saveAsTable("workspace.silver.sellers")

# COMMAND ----------

payments = (spark.table("workspace.bronze.order_payments")
    .dropDuplicates(["order_id", "payment_sequential"])
    .withColumn("payment_type", F.lower(F.trim("payment_type")))
    .withColumn("payment_value", F.round(F.col("payment_value").cast("double"), 2))
    .withColumn("silver_ts", F.current_timestamp()))
payments.write.format("delta").mode("overwrite").saveAsTable("workspace.silver.order_payments")

# COMMAND ----------

reviews = (spark.table("workspace.bronze.order_reviews")
    .dropDuplicates(["review_id", "order_id"])
    .withColumn("review_score", F.col("review_score").cast("int"))
    .withColumn("silver_ts", F.current_timestamp()))
reviews.write.format("delta").mode("overwrite").saveAsTable("workspace.silver.order_reviews")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'customers' t, (SELECT COUNT(*) FROM workspace.bronze.customers) b, (SELECT COUNT(*) FROM workspace.silver.customers) s
# MAGIC UNION ALL SELECT 'sellers', (SELECT COUNT(*) FROM workspace.bronze.sellers), (SELECT COUNT(*) FROM workspace.silver.sellers)
# MAGIC UNION ALL SELECT 'payments', (SELECT COUNT(*) FROM workspace.bronze.order_payments), (SELECT COUNT(*) FROM workspace.silver.order_payments)
# MAGIC UNION ALL SELECT 'reviews', (SELECT COUNT(*) FROM workspace.bronze.order_reviews), (SELECT COUNT(*) FROM workspace.silver.order_reviews);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT review_score, COUNT(*) AS n
# MAGIC FROM workspace.silver.order_reviews
# MAGIC GROUP BY review_score
# MAGIC ORDER BY review_score;

# COMMAND ----------

