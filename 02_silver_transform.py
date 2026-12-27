# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver transform + data quality gate
# MAGIC Casts types, quarantines invalid rows, dedupes, fails the task if too many rows are rejected, then MERGEs into `silver_orders`.

# COMMAND ----------

from datetime import date
from delta.tables import DeltaTable
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "job_practice")
dbutils.widgets.text("run_date", "")
dbutils.widgets.text("max_reject_pct", "20")   # lower this to e.g. 1 to force a failure

catalog  = dbutils.widgets.get("catalog")
schema   = dbutils.widgets.get("schema")
run_date = dbutils.widgets.get("run_date").strip() or str(date.today())
max_reject_pct = float(dbutils.widgets.get("max_reject_pct"))

bronze_tbl     = f"{catalog}.{schema}.bronze_orders"
silver_tbl     = f"{catalog}.{schema}.silver_orders"
quarantine_tbl = f"{catalog}.{schema}.quarantine_orders"

# COMMAND ----------

bronze = spark.table(bronze_tbl).filter(F.col("run_date") == run_date)
bronze_cnt = bronze.count()

# value set by the upstream task (debugValue is used when running the notebook by hand)
expected = dbutils.jobs.taskValues.get(taskKey="bronze_ingest", key="bronze_rows",
                                       default=-1, debugValue=-1)
if expected != -1 and expected != bronze_cnt:
    raise Exception(f"Row count mismatch: bronze task wrote {expected}, found {bronze_cnt}")

typed = (
    bronze
    .withColumn("order_id", F.trim("order_id"))
    .withColumn("quantity", F.col("quantity").cast("int"))
    .withColumn("unit_price", F.col("unit_price").cast("double"))
    .withColumn("order_ts", F.to_timestamp("order_ts"))
)

is_valid = F.coalesce(
    F.col("order_id").isNotNull() & (F.col("quantity") > 0) &
    (F.col("unit_price") > 0) & F.col("order_ts").isNotNull(),
    F.lit(False))

valid   = typed.filter(is_valid)
invalid = typed.filter(~is_valid)

# COMMAND ----------

# quarantine rejected rows (idempotent per run_date)
if spark.catalog.tableExists(quarantine_tbl):
    spark.sql(f"DELETE FROM {quarantine_tbl} WHERE run_date = '{run_date}'")
invalid.write.format("delta").mode("append").saveAsTable(quarantine_tbl)

invalid_cnt = spark.table(quarantine_tbl).filter(F.col("run_date") == run_date).count()
reject_pct = round(invalid_cnt * 100.0 / max(bronze_cnt, 1), 2)
print(f"bronze={bronze_cnt}  rejected={invalid_cnt} ({reject_pct}%)  threshold={max_reject_pct}%")

# data-quality gate: fail the task (and the job) before touching silver
# Validate rejected records against the configured data quality threshold.
if reject_pct > max_reject_pct:
    raise Exception(f"DQ gate failed: {reject_pct}% rejected > {max_reject_pct}% allowed")

# COMMAND ----------

clean = (
    valid.dropDuplicates(["order_id"])
    .withColumn("total_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    .withColumn("processed_at", F.current_timestamp())
)

if spark.catalog.tableExists(silver_tbl):
    (DeltaTable.forName(spark, silver_tbl).alias("t")
        .merge(clean.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
else:
    clean.write.format("delta").saveAsTable(silver_tbl)

silver_cnt = spark.table(silver_tbl).filter(F.col("run_date") == run_date).count()
dupes = bronze_cnt - invalid_cnt - silver_cnt
print(f"silver rows for {run_date}: {silver_cnt}  duplicates dropped: {dupes}")

dbutils.jobs.taskValues.set(key="silver_rows", value=silver_cnt)
dbutils.jobs.taskValues.set(key="rejected_rows", value=invalid_cnt)
