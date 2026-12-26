# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Gold aggregate
# MAGIC Daily sales by category and region -> `gold_daily_sales` (delete + append per run_date).

# COMMAND ----------

from datetime import date
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "job_practice")
dbutils.widgets.text("run_date", "")

catalog  = dbutils.widgets.get("catalog")
schema   = dbutils.widgets.get("schema")
run_date = dbutils.widgets.get("run_date").strip() or str(date.today())

silver_tbl = f"{catalog}.{schema}.silver_orders"
gold_tbl   = f"{catalog}.{schema}.gold_daily_sales"

silver_rows = dbutils.jobs.taskValues.get(taskKey="silver_transform", key="silver_rows",
                                          default=-1, debugValue=-1)
print(f"Upstream silver rows: {silver_rows}")

# COMMAND ----------

gold = (
    spark.table(silver_tbl)
    .filter(F.col("run_date") == run_date)
    .groupBy("run_date", "category", "region")
    .agg(
        F.countDistinct("order_id").alias("orders"),
        F.sum("quantity").alias("units_sold"),
        F.round(F.sum("total_amount"), 2).alias("revenue"),
        F.round(F.avg("total_amount"), 2).alias("avg_order_value"),
    )
    .withColumn("loaded_at", F.current_timestamp())
)

if spark.catalog.tableExists(gold_tbl):
    spark.sql(f"DELETE FROM {gold_tbl} WHERE run_date = '{run_date}'")

gold.write.format("delta").mode("append").saveAsTable(gold_tbl)

# COMMAND ----------

display(spark.table(gold_tbl).filter(F.col("run_date") == run_date).orderBy(F.desc("revenue")).limit(10))
