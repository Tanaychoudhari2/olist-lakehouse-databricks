# Databricks notebook source
from pyspark.sql import functions as F

bronze = spark.table("workspace.bronze.orders")
print("Bronze rows:", bronze.count())
bronze.printSchema()

# COMMAND ----------

silver = (
    bronze
    .dropDuplicates(["order_id"])
    .withColumn("order_status", F.lower(F.trim("order_status")))
    .withColumn(
        "delivery_days",
        F.datediff("order_delivered_customer_date", "order_purchase_timestamp")
    )
    .withColumn(
        "is_late",
        F.when(F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date"), True)
         .when(F.col("order_delivered_customer_date").isNotNull(), False)
    )
    .withColumn("silver_ts", F.current_timestamp())
)

silver.write.format("delta").mode("overwrite").saveAsTable("workspace.silver.orders")
print("Silver rows:", silver.count())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_status, COUNT(*) AS orders
# MAGIC FROM workspace.silver.orders
# MAGIC GROUP BY order_status
# MAGIC ORDER BY orders DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS delivered_orders,
# MAGIC        ROUND(100 * AVG(CASE WHEN is_late THEN 1 ELSE 0 END), 1) AS pct_late,
# MAGIC        ROUND(AVG(delivery_days), 1) AS avg_delivery_days
# MAGIC FROM workspace.silver.orders
# MAGIC WHERE is_late IS NOT NULL;

# COMMAND ----------

