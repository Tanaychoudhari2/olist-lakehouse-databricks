# Databricks notebook source
from pyspark.sql import functions as F

dim = (spark.table("workspace.silver.sellers")
       .select("seller_id", "seller_city", "seller_state")
       .withColumn("effective_from", F.to_timestamp(F.lit("2016-01-01")))
       .withColumn("effective_to", F.lit(None).cast("timestamp"))
       .withColumn("is_current", F.lit(True)))

dim.write.format("delta").mode("overwrite").saveAsTable("workspace.gold.dim_seller")
print("dim rows:", dim.count())

# COMMAND ----------

base = (spark.table("workspace.silver.sellers")
        .filter("seller_state <> 'PR'").orderBy("seller_id").limit(3))

changed = (base.select("seller_id")
           .withColumn("seller_city", F.lit("curitiba"))
           .withColumn("seller_state", F.lit("PR")))

new = spark.createDataFrame([("new_seller_001", "recife", "PE")],
                            ["seller_id", "seller_city", "seller_state"])

changed.unionByName(new).createOrReplaceTempView("seller_updates")
display(spark.table("seller_updates"))

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO workspace.gold.dim_seller AS t
# MAGIC USING (
# MAGIC   SELECT seller_id AS merge_key, seller_id, seller_city, seller_state
# MAGIC   FROM seller_updates
# MAGIC   UNION ALL
# MAGIC   SELECT NULL AS merge_key, u.seller_id, u.seller_city, u.seller_state
# MAGIC   FROM seller_updates u
# MAGIC   JOIN workspace.gold.dim_seller d
# MAGIC     ON u.seller_id = d.seller_id AND d.is_current = true
# MAGIC   WHERE u.seller_city <> d.seller_city OR u.seller_state <> d.seller_state
# MAGIC ) AS s
# MAGIC ON t.seller_id = s.merge_key AND t.is_current = true
# MAGIC WHEN MATCHED AND (t.seller_city <> s.seller_city OR t.seller_state <> s.seller_state) THEN
# MAGIC   UPDATE SET is_current = false, effective_to = current_timestamp()
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (seller_id, seller_city, seller_state, effective_from, effective_to, is_current)
# MAGIC   VALUES (s.seller_id, s.seller_city, s.seller_state, current_timestamp(), NULL, true);

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT seller_id, seller_city, seller_state, effective_from, effective_to, is_current
# MAGIC FROM workspace.gold.dim_seller
# MAGIC WHERE seller_id IN (SELECT seller_id FROM seller_updates)
# MAGIC ORDER BY seller_id, effective_from;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_rows, SUM(CAST(is_current AS INT)) AS current_rows
# MAGIC FROM workspace.gold.dim_seller;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.gold.dim_seller;

# COMMAND ----------

